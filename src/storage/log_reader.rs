//! Buffered sequential log readers.
//!
//! [`SegmentLogScanner`] reads committed frames from a single segment in file
//! order using one large sequential buffer: the 26-byte header and its payload
//! come from the same buffer, with no per-frame seek or small reads. It applies
//! the same validation/tear rules as recovery.
//!
//! [`LogReader`] layers sequence-ordered iteration across segments on top of
//! the segment scanner. It starts strictly after a sequence number and reports
//! a clear [`LogGap`] when compaction or retention removed frames that would
//! otherwise have to be delivered. It is the primitive recovery replay uses
//! and the building block for a future replication reader.
//!
//! Replication limitation: a gap means the log no longer contains every frame
//! after the requested sequence (compaction drops superseded versions and
//! retention deletes whole segments). A replication consumer must treat a
//! [`LogGap`] as a signal to resnapshot/re-bootstrap from the primary rather
//! than assuming contiguous frames.

#![allow(dead_code)]

use super::{
    COMPACTION_ID_BASE, FLAG_ENCRYPTED_METADATA, FLAG_ENCRYPTED_PAYLOAD, FLAG_PAYLOAD_V2,
    PositionalReader, SegmentFormat, TearKind, decode_frame_header, detect_segment_format,
    parse_payload_metadata, read_segment_footer,
};
use crate::cipher::{AadContext, Cipher};
use crate::error::LivenError;
use std::fs::{self, File};
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use super::scan_cancelled;

const READ_BUFFER_BYTES: usize = 256 * 1024;

/// Metadata decoded from a frame's (possibly decrypted) payload prefix.
#[derive(Debug, Clone)]
pub(crate) struct ParsedLogPayload {
    pub namespace: Vec<String>,
    pub stream_name: String,
    pub key: String,
}

/// One committed frame returned by a log reader.
#[derive(Debug, Clone)]
pub(crate) struct LogFrame {
    pub segment_id: u64,
    pub file_offset: u64,
    pub seq_id: u64,
    pub timestamp: i64,
    pub type_tag: u8,
    pub flags: u8,
    pub crc32: u32,
    /// Raw payload bytes exactly as stored on disk (an AEAD envelope when
    /// `FLAG_ENCRYPTED_PAYLOAD` is set).
    pub payload: Vec<u8>,
    /// Parsed metadata, or `None` when the frame's metadata is encrypted with a
    /// shredded key and cannot be read.
    pub parsed: Option<ParsedLogPayload>,
    /// True when the frame's key was crypto-shredded. Recovery skips these;
    /// replication can still copy the raw frame.
    pub shredded: bool,
}

/// Result of scanning one segment.
#[derive(Debug, Clone, Default)]
pub(crate) struct SegmentScanOutcome {
    /// Lowest seq over complete frames.
    pub min_seq: u64,
    /// Highest seq over complete frames (header + payload fit), ignoring
    /// CRC/decode failures. Used to pick the active segment.
    pub max_seq: u64,
    /// Whether the segment held at least one complete frame.
    pub has_frame: bool,
    /// Highest successfully-decoded seq before a tear, used for resync.
    pub max_seq_in_prefix: u64,
    /// Unencrypted frames seen, including frames at or below the start
    /// watermark (needed by Required-mode reporting).
    pub plaintext_frames: usize,
    /// The tear that stopped this segment, if any.
    pub tear: Option<super::DeferredTear>,
}

/// Buffered sequential scanner for one segment.
pub(crate) struct SegmentLogScanner {
    reader: BufReader<File>,
    segment_id: u64,
    file_len: u64,
    scan_end: u64,
    pos: u64,
    after_seq: u64,
    allow_partial_footer: bool,
    cipher: Option<Arc<dyn Cipher>>,
    done: bool,
    outcome: SegmentScanOutcome,
}

impl SegmentLogScanner {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        file: File,
        segment_id: u64,
        file_len: u64,
        scan_end: u64,
        frame_start: u64,
        after_seq: u64,
        allow_partial_footer: bool,
        cipher: Option<Arc<dyn Cipher>>,
    ) -> crate::error::Result<Self> {
        let mut reader = BufReader::with_capacity(READ_BUFFER_BYTES, file);
        reader
            .seek(SeekFrom::Start(frame_start))
            .map_err(LivenError::Io)?;
        Ok(Self {
            reader,
            segment_id,
            file_len,
            scan_end,
            pos: frame_start,
            after_seq,
            allow_partial_footer,
            cipher,
            done: false,
            outcome: SegmentScanOutcome {
                min_seq: u64::MAX,
                ..SegmentScanOutcome::default()
            },
        })
    }

    pub(crate) fn outcome(&self) -> &SegmentScanOutcome {
        &self.outcome
    }

    /// Consume the scanner, returning the underlying file and its scan result.
    pub(crate) fn finish(self) -> (File, SegmentScanOutcome) {
        (self.reader.into_inner(), self.outcome)
    }

    fn stop_with_tear(
        &mut self,
        offset: u64,
        kind: TearKind,
        declared_payload_len: u64,
        parse_error: Option<String>,
    ) {
        self.done = true;
        self.outcome.tear = Some(super::DeferredTear {
            segment_id: self.segment_id,
            file_len: self.file_len,
            offset,
            max_seq_in_prefix: self.outcome.max_seq_in_prefix,
            kind,
            declared_payload_len,
            parse_error,
        });
    }

    /// Return the next committed frame whose sequence is greater than
    /// `after_seq`, or `None` at the end of the segment or at a tear.
    pub(crate) fn next_frame(&mut self) -> crate::error::Result<Option<LogFrame>> {
        self.next_frame_through(u64::MAX, None)
    }

    fn next_frame_through(
        &mut self,
        target_seq: u64,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Option<LogFrame>> {
        if self.done {
            return Ok(None);
        }
        loop {
            if scan_cancelled(cancel) {
                return Ok(None);
            }
            if self.pos + 26 > self.scan_end {
                if self.pos < self.scan_end {
                    let offset = self.pos;
                    self.stop_with_tear(offset, TearKind::Trailing, 0, None);
                }
                self.done = true;
                return Ok(None);
            }
            let frame_offset = self.pos;
            let mut header = [0u8; 26];
            if self.reader.read_exact(&mut header).is_err() {
                // Partial header at end of file — torn write.
                if frame_offset < self.scan_end {
                    self.stop_with_tear(frame_offset, TearKind::Header, 0, None);
                }
                self.done = true;
                return Ok(None);
            }
            // A torn footer write leaves the footer magic at a frame boundary.
            // Never parse it as a frame; stop here and let recovery truncate
            // the active segment.
            if self.allow_partial_footer && header[..8] == super::footer::FOOTER_MAGIC {
                self.stop_with_tear(frame_offset, TearKind::Trailing, 0, None);
                return Ok(None);
            }
            let (seq_id, timestamp, type_tag, flags, payload_len, declared_crc) =
                decode_frame_header(&header);
            if seq_id > target_seq {
                self.done = true;
                return Ok(None);
            }
            let frame_len = 26u64 + payload_len as u64;
            if frame_offset + frame_len > self.scan_end {
                self.stop_with_tear(frame_offset, TearKind::Payload, payload_len as u64, None);
                return Ok(None);
            }

            // A complete frame (header and payload both fit). Count it for
            // active-id selection before any CRC/decode validation.
            self.outcome.max_seq = self.outcome.max_seq.max(seq_id);
            self.outcome.min_seq = self.outcome.min_seq.min(seq_id);
            self.outcome.has_frame = true;
            let next_pos = frame_offset + frame_len;

            if seq_id <= self.after_seq {
                // Frames already covered by a snapshot or before the requested
                // start are only counted, never validated or decoded.
                if flags & FLAG_ENCRYPTED_PAYLOAD == 0 {
                    self.outcome.plaintext_frames += 1;
                }
                self.outcome.max_seq_in_prefix = self.outcome.max_seq_in_prefix.max(seq_id);
                // Skip the payload without copying it. Within the buffer this
                // is just a pointer move (no syscall).
                self.reader
                    .seek_relative(payload_len as i64)
                    .map_err(LivenError::Io)?;
                self.pos = next_pos;
                continue;
            }

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 {
                self.reader
                    .read_exact(&mut payload)
                    .map_err(LivenError::Io)?;
            }
            if crc32fast::hash(&payload) != declared_crc {
                self.stop_with_tear(frame_offset, TearKind::Crc, 0, None);
                return Ok(None);
            }
            if flags & FLAG_ENCRYPTED_PAYLOAD == 0 {
                self.outcome.plaintext_frames += 1;
            }
            let payload_v2 = flags & FLAG_PAYLOAD_V2 != 0;

            let mut shredded = false;
            let decrypted: Option<Vec<u8>> = if flags & FLAG_ENCRYPTED_PAYLOAD != 0 {
                let Some(cipher) = self.cipher.as_deref() else {
                    return Err(LivenError::EncryptedPayloadUnsupported {
                        segment_id: self.segment_id,
                        offset: frame_offset,
                    });
                };
                if flags & FLAG_ENCRYPTED_METADATA != 0 {
                    if cipher.key_shredded(&payload) {
                        shredded = true;
                        None
                    } else {
                        let aad = AadContext {
                            seq_id,
                            timestamp,
                            type_tag,
                            flags,
                            payload_len: payload.len() as u32,
                            metadata: &[],
                        };
                        Some(cipher.decrypt(&aad, &payload)?)
                    }
                } else {
                    if let Ok(parsed) = parse_payload_metadata(&payload, payload_v2)
                        && cipher.key_shredded(&payload[parsed.value_offset..])
                    {
                        shredded = true;
                    }
                    None
                }
            } else {
                None
            };

            let parsed = if flags & FLAG_ENCRYPTED_PAYLOAD != 0
                && flags & FLAG_ENCRYPTED_METADATA != 0
                && shredded
            {
                None
            } else {
                let meta_bytes: &[u8] = decrypted.as_deref().unwrap_or(&payload);
                match parse_payload_metadata(meta_bytes, payload_v2) {
                    Ok(parsed) => Some(ParsedLogPayload {
                        namespace: parsed.namespace,
                        stream_name: parsed.stream_name.to_string(),
                        key: parsed.key.to_string(),
                    }),
                    Err(e) => {
                        self.stop_with_tear(frame_offset, TearKind::Parse, 0, Some(e.to_string()));
                        return Ok(None);
                    }
                }
            };

            if !shredded {
                self.outcome.max_seq_in_prefix = self.outcome.max_seq_in_prefix.max(seq_id);
            }
            self.pos = next_pos;
            return Ok(Some(LogFrame {
                segment_id: self.segment_id,
                file_offset: frame_offset,
                seq_id,
                timestamp,
                type_tag,
                flags,
                crc32: declared_crc,
                payload,
                parsed,
                shredded,
            }));
        }
    }
}

/// Frames after the requested sequence are no longer all present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LogGap {
    /// Highest contiguous sequence delivered before the gap (`after_seq` if the
    /// gap is at the very start).
    pub after_seq: u64,
    /// Sequence number of the next frame that does exist.
    pub next_seq: u64,
}

impl std::fmt::Display for LogGap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "log gap: frames after sequence {} are not all present (next available sequence is {})",
            self.after_seq, self.next_seq
        )
    }
}

/// One step from [`LogReader`].
pub(crate) enum LogReadStep {
    Frame(LogFrame),
    Gap(LogGap),
    End,
}

struct SegmentDescriptor {
    segment_id: u64,
    path: PathBuf,
    file_len: u64,
    frame_start: u64,
    scan_end: u64,
    allow_partial_footer: bool,
    first_seq: u64,
}

/// Sequence-ordered reader across all segment files in a data directory.
///
/// It assumes frames within each segment are stored in non-decreasing sequence
/// order (normal appends and compaction output both satisfy this) and orders
/// segments by their first sequence number, so a compacted segment (reserved
/// high file id, older sequences) is read at the right point. Torn tails end
/// the segment early; they are not reported as committed frames.
pub(crate) struct LogReader {
    _dir: PathBuf,
    cipher: Option<Arc<dyn Cipher>>,
    after_seq: u64,
    target_seq: u64,
    segments: Vec<SegmentDescriptor>,
    next_segment: usize,
    current: Option<SegmentLogScanner>,
    last_seen_seq: u64,
    expected_next: u64,
    pending: Option<LogFrame>,
    finished: bool,
}

impl LogReader {
    /// Open a reader over `data_dir` that yields committed frames with
    /// sequence greater than `after_seq` in sequence order.
    pub(crate) fn open(
        data_dir: impl AsRef<Path>,
        after_seq: u64,
        cipher: Option<Arc<dyn Cipher>>,
    ) -> crate::error::Result<Self> {
        Ok(
            Self::open_filtered(data_dir, after_seq, u64::MAX, cipher, None, |_| true)?
                .expect("uncancellable log reader"),
        )
    }

    /// Apply the caller's publication filter before opening segment files.
    /// Cancellation returns no reader rather than a partial inventory.
    pub(crate) fn open_filtered(
        data_dir: impl AsRef<Path>,
        after_seq: u64,
        target_seq: u64,
        cipher: Option<Arc<dyn Cipher>>,
        cancel: Option<&AtomicBool>,
        include_segment: impl Fn(u64) -> bool,
    ) -> crate::error::Result<Option<Self>> {
        if scan_cancelled(cancel) {
            return Ok(None);
        }
        let dir = data_dir.as_ref().to_path_buf();
        let mut all_segments = Vec::new();
        for entry in fs::read_dir(&dir).map_err(LivenError::Io)? {
            if scan_cancelled(cancel) {
                return Ok(None);
            }
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
                && include_segment(segment_id)
            {
                all_segments.push((segment_id, path));
            }
        }
        all_segments.sort_by_key(|(id, _)| *id);
        let max_normal_segment_id = all_segments
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| *id < COMPACTION_ID_BASE)
            .max()
            .unwrap_or(0);

        let mut segments = Vec::new();
        for (segment_id, path) in all_segments {
            if scan_cancelled(cancel) {
                return Ok(None);
            }
            let file = File::open(&path).map_err(LivenError::Io)?;
            let file_len = file.metadata().map_err(LivenError::Io)?.len();
            let (format, frame_start) = detect_segment_format(&file, segment_id)?;
            let mut scan_end = file_len;
            let mut allow_partial_footer = false;
            match format {
                SegmentFormat::V2TornHeader => continue,
                SegmentFormat::V3 => match read_segment_footer(&file, file_len)? {
                    Some((_, start)) => {
                        scan_end = start;
                        allow_partial_footer = false;
                    }
                    None => {
                        if segment_id != max_normal_segment_id || segment_id >= COMPACTION_ID_BASE {
                            return Err(LivenError::Integrity(format!(
                                "sealed v3 segment {segment_id} has no footer"
                            )));
                        }
                        allow_partial_footer = true;
                    }
                },
                SegmentFormat::V1 | SegmentFormat::V2 => {}
            }
            let Some(first_seq) = read_first_frame_seq(&file, frame_start, scan_end) else {
                continue;
            };
            if first_seq > target_seq {
                continue;
            }
            segments.push(SegmentDescriptor {
                segment_id,
                path,
                file_len,
                frame_start,
                scan_end,
                allow_partial_footer,
                first_seq,
            });
        }
        segments.sort_by_key(|d| (d.first_seq, d.segment_id));
        if scan_cancelled(cancel) {
            return Ok(None);
        }
        Ok(Some(Self {
            _dir: dir,
            cipher,
            after_seq,
            target_seq,
            segments,
            next_segment: 0,
            current: None,
            last_seen_seq: after_seq,
            expected_next: after_seq.saturating_add(1),
            pending: None,
            finished: false,
        }))
    }

    fn open_next_segment(&mut self) -> crate::error::Result<bool> {
        if self.next_segment < self.segments.len() {
            let index = self.next_segment;
            self.next_segment += 1;
            let descriptor = &self.segments[index];
            let file = File::open(&descriptor.path).map_err(LivenError::Io)?;
            let start_after = self.after_seq.max(self.last_seen_seq);
            self.current = Some(SegmentLogScanner::new(
                file,
                descriptor.segment_id,
                descriptor.file_len,
                descriptor.scan_end,
                descriptor.frame_start,
                start_after,
                descriptor.allow_partial_footer,
                self.cipher.clone(),
            )?);
            return Ok(true);
        }
        Ok(false)
    }

    /// Yield the next sequence-ordered frame, a gap marker, or end.
    pub(crate) fn next(&mut self) -> crate::error::Result<LogReadStep> {
        self.next_with_cancel(None)
    }

    /// Yield frames through the target. The caller must check cancellation
    /// before treating `End` as exhaustion.
    pub(crate) fn next_with_cancel(
        &mut self,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<LogReadStep> {
        if scan_cancelled(cancel) || self.last_seen_seq >= self.target_seq {
            return Ok(LogReadStep::End);
        }
        if let Some(frame) = self.pending.take() {
            self.expected_next = frame.seq_id.saturating_add(1);
            self.last_seen_seq = self.last_seen_seq.max(frame.seq_id);
            return Ok(LogReadStep::Frame(frame));
        }
        loop {
            if scan_cancelled(cancel) || self.finished {
                return Ok(LogReadStep::End);
            }
            if self.current.is_none() && !self.open_next_segment()? {
                self.finished = true;
                return Ok(LogReadStep::End);
            }
            let next = self
                .current
                .as_mut()
                .expect("current scanner")
                .next_frame_through(self.target_seq, cancel)?;
            if scan_cancelled(cancel) {
                return Ok(LogReadStep::End);
            }
            match next {
                Some(frame) => {
                    if frame.seq_id > self.expected_next {
                        let gap = LogGap {
                            after_seq: self.expected_next.saturating_sub(1),
                            next_seq: frame.seq_id,
                        };
                        self.pending = Some(frame);
                        return Ok(LogReadStep::Gap(gap));
                    }
                    self.expected_next = frame.seq_id.saturating_add(1);
                    self.last_seen_seq = self.last_seen_seq.max(frame.seq_id);
                    return Ok(LogReadStep::Frame(frame));
                }
                None => {
                    self.current = None;
                }
            }
        }
    }

    /// Convenience for callers that only need the next frame and treat a gap
    /// as an error.
    pub(crate) fn next_frame(&mut self) -> crate::error::Result<Option<LogFrame>> {
        match self.next()? {
            LogReadStep::Frame(frame) => Ok(Some(frame)),
            LogReadStep::Gap(gap) => Err(LivenError::Integrity(gap.to_string())),
            LogReadStep::End => Ok(None),
        }
    }
}

pub(crate) fn read_first_frame_seq(file: &File, frame_start: u64, scan_end: u64) -> Option<u64> {
    if frame_start + 26 > scan_end {
        return None;
    }
    let mut header = [0u8; 26];
    file.read_exact_at(&mut header, frame_start).ok()?;
    let (seq_id, _, _, _, payload_len, _) = decode_frame_header(&header);
    if frame_start + 26 + payload_len as u64 > scan_end {
        return None;
    }
    Some(seq_id)
}

/// First committed frame sequence in a segment file, if any.
pub(crate) fn first_seq_in_segment_file(path: &Path, segment_id: u64) -> Option<u64> {
    let file = File::open(path).ok()?;
    let file_len = file.metadata().ok()?.len();
    let (format, frame_start) = detect_segment_format(&file, segment_id).ok()?;
    if format == SegmentFormat::V2TornHeader {
        return None;
    }
    let mut scan_end = file_len;
    if format == SegmentFormat::V3
        && let Ok(Some((_, start))) = read_segment_footer(&file, file_len)
    {
        scan_end = start;
    }
    read_first_frame_seq(&file, frame_start, scan_end)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "crypto")]
    use crate::cipher::EncryptionMode;
    use crate::storage::{
        FLAG_ACTIVE, FLAG_TOMBSTONE, StorageOptions, detect_segment_format, parse_payload_metadata,
        read_segment_footer,
    };
    use crate::types::DataValue;
    use std::io::{Read, Seek, SeekFrom};
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn append_plain(dir: &std::path::Path, n: usize, segment_size: u64) -> u64 {
        let engine = StorageOptions::new(dir)
            .segment_size(segment_size)
            .snapshot_interval_secs(0)
            .open()
            .unwrap();
        for i in 0..n {
            engine
                .append("s", &format!("k{i:04}"), DataValue::Int(i as i64), false)
                .unwrap();
        }
        let last = engine.last_sequence_id();
        drop(engine);
        last
    }

    fn collect_steps(dir: &std::path::Path, after: u64) -> (Vec<LogFrame>, Vec<LogGap>) {
        let mut reader = LogReader::open(dir, after, None).unwrap();
        let mut frames = Vec::new();
        let mut gaps = Vec::new();
        loop {
            match reader.next().unwrap() {
                LogReadStep::Frame(frame) => frames.push(frame),
                LogReadStep::Gap(gap) => gaps.push(gap),
                LogReadStep::End => break,
            }
        }
        (frames, gaps)
    }

    #[test]
    fn reader_reads_from_start_middle_boundary_tail_and_past_end() {
        let dir = tempdir().unwrap();
        append_plain(dir.path(), 80, 512);

        let (all, gaps) = collect_steps(dir.path(), 0);
        assert!(gaps.is_empty());
        let seqs: Vec<u64> = all.iter().map(|f| f.seq_id).collect();
        assert_eq!(seqs, (1..=80).collect::<Vec<_>>());
        assert!(all.windows(2).all(|w| w[0].seq_id < w[1].seq_id));

        // Middle.
        let (middle, gaps) = collect_steps(dir.path(), 30);
        assert!(gaps.is_empty());
        assert_eq!(
            middle.iter().map(|f| f.seq_id).collect::<Vec<_>>(),
            (31..=80).collect::<Vec<_>>()
        );

        // A segment boundary: find where the segment id changes.
        let boundary = all
            .windows(2)
            .find(|w| w[0].segment_id != w[1].segment_id)
            .map(|w| w[0].seq_id)
            .expect("dataset should span multiple segments");
        let (after_boundary, gaps) = collect_steps(dir.path(), boundary);
        assert!(gaps.is_empty());
        assert_eq!(after_boundary[0].seq_id, boundary + 1);
        assert_eq!(
            after_boundary[0].segment_id,
            all[boundary as usize].segment_id
        );

        // Active tail and past the end.
        let (tail, _) = collect_steps(dir.path(), 79);
        assert_eq!(tail.iter().map(|f| f.seq_id).collect::<Vec<_>>(), vec![80]);
        let (past, gaps) = collect_steps(dir.path(), 80);
        assert!(past.is_empty() && gaps.is_empty());
        let (way_past, gaps) = collect_steps(dir.path(), 1_000);
        assert!(way_past.is_empty() && gaps.is_empty());
    }

    #[test]
    fn filtered_reader_stops_at_the_target_inside_a_segment() {
        let dir = tempdir().unwrap();
        append_plain(dir.path(), 10, 1024 * 1024);
        let mut reader = LogReader::open_filtered(dir.path(), 6, 8, None, None, |_| true)
            .unwrap()
            .unwrap();
        assert_eq!(reader.next_frame().unwrap().unwrap().seq_id, 7);
        assert_eq!(reader.next_frame().unwrap().unwrap().seq_id, 8);
        assert!(matches!(reader.next().unwrap(), LogReadStep::End));
    }

    #[test]
    fn reader_reports_a_gap_when_compaction_removes_frames() {
        let dir = tempdir().unwrap();
        {
            let engine = StorageOptions::new(dir.path())
                .segment_size(512)
                .snapshot_interval_secs(0)
                .open()
                .unwrap();
            for i in 0..20 {
                engine
                    .append("s", &format!("k{i}"), DataValue::Int(i), false)
                    .unwrap();
            }
            // Update k5 into the active segment; its older frame becomes dead.
            engine.replace("s", "k5", DataValue::Int(555)).unwrap();
            engine.compact().unwrap();
        }

        let (frames, gaps) = collect_steps(dir.path(), 0);
        assert_eq!(
            gaps,
            vec![LogGap {
                after_seq: 5,
                next_seq: 7
            }],
            "the compacted-away old version of k5 must be reported as a gap"
        );
        let seqs: Vec<u64> = frames.iter().map(|f| f.seq_id).collect();
        assert!(
            seqs.windows(2).all(|w| w[0] < w[1]),
            "frames must be in sequence order"
        );
        assert!(!seqs.contains(&6));
        assert!(seqs.contains(&21));
    }

    #[test]
    fn reader_stops_at_an_active_torn_tail() {
        let dir = tempdir().unwrap();
        append_plain(dir.path(), 10, 1024 * 1024);
        let (all, _) = collect_steps(dir.path(), 0);
        let last = all.last().unwrap();
        let path = dir.path().join(format!("{:020}.liven", last.segment_id));
        let cut = last.file_offset + 26 + 5;
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(cut).unwrap();

        let (frames, gaps) = collect_steps(dir.path(), 0);
        assert!(gaps.is_empty());
        assert_eq!(
            frames.iter().map(|f| f.seq_id).collect::<Vec<_>>(),
            (1..=9).collect::<Vec<_>>(),
            "the torn final frame must not be returned"
        );
    }

    #[test]
    fn compaction_output_is_read_in_sequence_order() {
        let dir = tempdir().unwrap();
        append_plain(dir.path(), 30, 512);
        {
            let engine = StorageOptions::new(dir.path())
                .segment_size(512)
                .snapshot_interval_secs(0)
                .open()
                .unwrap();
            engine.compact().unwrap();
        }
        let (frames, gaps) = collect_steps(dir.path(), 0);
        assert!(gaps.is_empty());
        let seqs: Vec<u64> = frames.iter().map(|f| f.seq_id).collect();
        assert!(seqs.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(seqs, (1..=30).collect::<Vec<_>>());
    }

    #[test]
    fn replay_matches_the_old_frame_walk_on_updates_tombstones_drops_compaction_and_retention() {
        let dir = tempdir().unwrap();
        {
            let engine = StorageOptions::new(dir.path())
                .segment_size(400)
                .snapshot_interval_secs(0)
                .open()
                .unwrap();
            for i in 0..30 {
                engine
                    .append("s1", &format!("k{i}"), DataValue::Int(i), false)
                    .unwrap();
            }
            for i in 0..10 {
                engine
                    .replace("s1", &format!("k{i}"), DataValue::Int(100 + i))
                    .unwrap();
            }
            let tombstones: Vec<String> = (10..15).map(|i| format!("k{i}")).collect();
            engine.append_tombstone_batch("s1", &tombstones).unwrap();
            engine
                .append("s2", "x", DataValue::String("drop me".into()), false)
                .unwrap();
            engine.append_drop_marker_ns(&[], "s2").unwrap();
            engine.compact().unwrap();
        }
        assert_scanner_matches_legacy(dir.path(), None);

        // Index-state check: recovery from the log (no snapshot) must reflect
        // updates, tombstones and the stream drop.
        let _ = std::fs::remove_dir_all(dir.path().join("snapshots"));
        let engine = StorageOptions::new(dir.path())
            .segment_size(400)
            .snapshot_interval_secs(0)
            .open()
            .unwrap();
        for i in 0..10 {
            assert_eq!(
                engine.get("s1", &format!("k{i}")).unwrap().unwrap().value,
                DataValue::Int(100 + i)
            );
        }
        for i in 10..15 {
            assert!(engine.get("s1", &format!("k{i}")).unwrap().is_none());
        }
        for i in 15..30 {
            assert_eq!(
                engine.get("s1", &format!("k{i}")).unwrap().unwrap().value,
                DataValue::Int(i)
            );
        }
        assert!(!engine.list_streams().contains(&"s2".to_string()));
    }

    #[test]
    fn replay_matches_the_old_frame_walk_after_retention_and_torn_tails() {
        let dir = tempdir().unwrap();
        append_plain(dir.path(), 12, 512);
        {
            let engine = StorageOptions::new(dir.path())
                .segment_size(512)
                .snapshot_interval_secs(0)
                .open()
                .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(25));
            engine.set_default_retention(1);
            engine.enforce_retention().unwrap();
        }
        assert_scanner_matches_legacy(dir.path(), None);

        // Torn tail in the active segment.
        let dir2 = tempdir().unwrap();
        append_plain(dir2.path(), 12, 1024 * 1024);
        let seg = newest_segment(dir2.path());
        let len = std::fs::metadata(&seg).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&seg)
            .unwrap()
            .set_len(len - 7)
            .unwrap();
        assert_scanner_matches_legacy(dir2.path(), None);
    }

    fn newest_segment(dir: &std::path::Path) -> PathBuf {
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
            .collect();
        files.sort();
        files.pop().unwrap()
    }

    #[derive(Debug, PartialEq, Eq)]
    struct LegacyFrame {
        segment_id: u64,
        offset: u64,
        seq_id: u64,
        timestamp: i64,
        flags: u8,
        parsed: Option<(Vec<String>, String, String)>,
        shredded: bool,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct LegacyTear {
        offset: u64,
        max_seq_in_prefix: u64,
        kind: &'static str,
        declared_payload_len: u64,
        parse_error: Option<String>,
    }

    fn tear_name(kind: TearKind) -> &'static str {
        match kind {
            TearKind::Header => "header",
            TearKind::Payload => "payload",
            TearKind::Crc => "crc",
            TearKind::Parse => "parse",
            TearKind::Trailing => "trailing",
        }
    }

    /// The pre-reader walk: one seek and two small reads per frame. Used as the
    /// reference for the buffered scanner.
    fn legacy_scan(
        path: &std::path::Path,
        segment_id: u64,
        cipher: Option<&dyn Cipher>,
    ) -> (Vec<LegacyFrame>, Option<LegacyTear>) {
        let mut file = File::open(path).unwrap();
        let file_len = file.metadata().unwrap().len();
        let (format, frame_start) = detect_segment_format(&file, segment_id).unwrap();
        if format == SegmentFormat::V2TornHeader {
            return (Vec::new(), None);
        }
        let mut scan_end = file_len;
        let mut allow_partial_footer = false;
        if format == SegmentFormat::V3 {
            match read_segment_footer(&file, file_len).unwrap() {
                Some((_, start)) => scan_end = start,
                None => allow_partial_footer = true,
            }
        }
        let mut frames = Vec::new();
        let mut tear: Option<LegacyTear> = None;
        let mut max_seq_in_prefix = 0u64;
        let mut offset = frame_start;
        let mut header = [0u8; 26];
        let mut torn = false;
        while offset + 26 <= scan_end {
            file.seek(SeekFrom::Start(offset)).unwrap();
            if file.read_exact(&mut header).is_err() {
                if offset < scan_end {
                    tear = Some(LegacyTear {
                        offset,
                        max_seq_in_prefix,
                        kind: "header",
                        declared_payload_len: 0,
                        parse_error: None,
                    });
                    torn = true;
                }
                break;
            }
            if allow_partial_footer && header[..8] == super::super::footer::FOOTER_MAGIC {
                tear = Some(LegacyTear {
                    offset,
                    max_seq_in_prefix,
                    kind: "trailing",
                    declared_payload_len: 0,
                    parse_error: None,
                });
                torn = true;
                break;
            }
            let (seq_id, timestamp, type_tag, flags, payload_len, crc) =
                decode_frame_header(&header);
            let frame_len = 26 + payload_len as u64;
            if offset + frame_len > scan_end {
                tear = Some(LegacyTear {
                    offset,
                    max_seq_in_prefix,
                    kind: "payload",
                    declared_payload_len: payload_len as u64,
                    parse_error: None,
                });
                torn = true;
                break;
            }
            let mut payload = vec![0u8; payload_len];
            file.read_exact(&mut payload).unwrap();
            if crc32fast::hash(&payload) != crc {
                tear = Some(LegacyTear {
                    offset,
                    max_seq_in_prefix,
                    kind: "crc",
                    declared_payload_len: 0,
                    parse_error: None,
                });
                torn = true;
                break;
            }
            let payload_v2 = flags & FLAG_PAYLOAD_V2 != 0;
            let mut shredded = false;
            let decrypted: Option<Vec<u8>> = if flags & FLAG_ENCRYPTED_PAYLOAD != 0 {
                let cipher = cipher.expect("cipher");
                if flags & FLAG_ENCRYPTED_METADATA != 0 {
                    if cipher.key_shredded(&payload) {
                        shredded = true;
                        None
                    } else {
                        let aad = AadContext {
                            seq_id,
                            timestamp,
                            type_tag,
                            flags,
                            payload_len: payload.len() as u32,
                            metadata: &[],
                        };
                        Some(cipher.decrypt(&aad, &payload).unwrap())
                    }
                } else {
                    if let Ok(parsed) = parse_payload_metadata(&payload, payload_v2)
                        && cipher.key_shredded(&payload[parsed.value_offset..])
                    {
                        shredded = true;
                    }
                    None
                }
            } else {
                None
            };
            let parsed = if flags & FLAG_ENCRYPTED_PAYLOAD != 0
                && flags & FLAG_ENCRYPTED_METADATA != 0
                && shredded
            {
                None
            } else {
                let meta = decrypted.as_deref().unwrap_or(&payload);
                match parse_payload_metadata(meta, payload_v2) {
                    Ok(p) => Some((p.namespace, p.stream_name.to_string(), p.key.to_string())),
                    Err(e) => {
                        tear = Some(LegacyTear {
                            offset,
                            max_seq_in_prefix,
                            kind: "parse",
                            declared_payload_len: 0,
                            parse_error: Some(e.to_string()),
                        });
                        torn = true;
                        break;
                    }
                }
            };
            if !shredded {
                max_seq_in_prefix = max_seq_in_prefix.max(seq_id);
            }
            frames.push(LegacyFrame {
                segment_id,
                offset,
                seq_id,
                timestamp,
                flags,
                parsed,
                shredded,
            });
            offset += frame_len;
        }
        if !torn && offset < scan_end {
            tear = Some(LegacyTear {
                offset,
                max_seq_in_prefix,
                kind: "trailing",
                declared_payload_len: 0,
                parse_error: None,
            });
        }
        (frames, tear)
    }

    fn assert_scanner_matches_legacy(dir: &std::path::Path, cipher: Option<Arc<dyn Cipher>>) {
        let mut files: Vec<(u64, PathBuf)> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let p = e.path();
                if p.extension().and_then(|s| s.to_str()) != Some("liven") {
                    return None;
                }
                let id = p.file_stem()?.to_str()?.parse::<u64>().ok()?;
                Some((id, p))
            })
            .collect();
        files.sort_by_key(|(id, _)| *id);
        for (segment_id, path) in files {
            let (legacy, legacy_tear) = legacy_scan(&path, segment_id, cipher.as_deref());
            let file = File::open(&path).unwrap();
            let file_len = file.metadata().unwrap().len();
            let (format, frame_start) = detect_segment_format(&file, segment_id).unwrap();
            if format == SegmentFormat::V2TornHeader {
                assert!(legacy.is_empty());
                continue;
            }
            let mut scan_end = file_len;
            let mut allow_partial_footer = false;
            if format == SegmentFormat::V3 {
                match read_segment_footer(&file, file_len).unwrap() {
                    Some((_, start)) => scan_end = start,
                    None => allow_partial_footer = true,
                }
            }
            let mut scanner = SegmentLogScanner::new(
                file,
                segment_id,
                file_len,
                scan_end,
                frame_start,
                0,
                allow_partial_footer,
                cipher.clone(),
            )
            .unwrap();
            let mut got = Vec::new();
            while let Some(frame) = scanner.next_frame().unwrap() {
                got.push(LegacyFrame {
                    segment_id: frame.segment_id,
                    offset: frame.file_offset,
                    seq_id: frame.seq_id,
                    timestamp: frame.timestamp,
                    flags: frame.flags,
                    parsed: frame.parsed.map(|p| (p.namespace, p.stream_name, p.key)),
                    shredded: frame.shredded,
                });
            }
            let (_, outcome) = scanner.finish();
            assert_eq!(got, legacy, "frame scan mismatch for segment {segment_id}");
            let got_tear = outcome.tear.map(|t| LegacyTear {
                offset: t.offset,
                max_seq_in_prefix: t.max_seq_in_prefix,
                kind: tear_name(t.kind),
                declared_payload_len: t.declared_payload_len,
                parse_error: t.parse_error,
            });
            assert_eq!(
                got_tear, legacy_tear,
                "tear mismatch for segment {segment_id}"
            );
        }
    }

    #[test]
    fn scanner_and_legacy_walk_agree_on_tombstone_flags() {
        let dir = tempdir().unwrap();
        {
            let engine = StorageOptions::new(dir.path())
                .segment_size(512)
                .snapshot_interval_secs(0)
                .open()
                .unwrap();
            engine.append("s", "a", DataValue::Int(1), false).unwrap();
            engine
                .append_tombstone_batch("s", &["a".to_string()])
                .unwrap();
        }
        assert_scanner_matches_legacy(dir.path(), None);
        let (frames, _) = collect_steps(dir.path(), 0);
        assert!(frames.iter().any(|f| f.flags & FLAG_ACTIVE != 0));
        assert!(frames.iter().any(|f| f.flags & FLAG_TOMBSTONE != 0));
    }

    #[cfg(feature = "crypto")]
    #[test]
    fn reader_decrypts_encrypted_metadata_and_matches_legacy_walk() {
        use crate::crypto::{MasterKey, MasterKeyConfig, open};
        let root = tempdir().unwrap();
        let data = root.path().join("data");
        let key = root.path().join("master.key");
        std::fs::create_dir_all(&data).unwrap();
        MasterKey::generate().save(&key).unwrap();
        let cipher: Arc<dyn Cipher> = Arc::new(
            open(
                &data,
                &MasterKeyConfig {
                    path: Some(key),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        {
            let engine = StorageOptions::new(&data)
                .segment_size(512)
                .snapshot_interval_secs(0)
                .encryption_mode(EncryptionMode::On)
                .encrypt_metadata(true)
                .cipher(cipher.clone())
                .open()
                .unwrap();
            for i in 0..20 {
                engine
                    .append("s", &format!("k{i}"), DataValue::Int(i), false)
                    .unwrap();
            }
            engine
                .replace("s", "k5", DataValue::String("updated".into()))
                .unwrap();
            engine
                .append_tombstone_batch("s", &["k6".to_string()])
                .unwrap();
            engine.compact().unwrap();
        }
        assert_scanner_matches_legacy(&data, Some(cipher.clone()));
        let mut reader = LogReader::open(&data, 0, Some(cipher)).unwrap();
        let mut n = 0;
        loop {
            match reader.next().unwrap() {
                LogReadStep::Frame(frame) => {
                    assert!(frame.parsed.is_some(), "encrypted metadata should decrypt");
                    n += 1;
                }
                LogReadStep::Gap(_) => {}
                LogReadStep::End => break,
            }
        }
        assert!(n > 0);
    }
}
