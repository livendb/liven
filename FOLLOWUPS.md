# Follow-ups

## Phase 0, step 7 — structured native `Err` frame

The native wire currently carries errors as `LivenFrame::Err(String)` (a
`<code>: <message>` string after Phase 0). A structured frame is wanted:

```text
LivenFrame::ErrStructured { code: String, message: String, details: Option<String> }
```

Send it only when the peer negotiated `protocol_version >= 2` in
`LivenFrame::Connect`; keep `Err(String)` for v0/v1 peers. This needs a new
frame discriminator (the codec currently uses `0x02` for MessagePack and
`0x03` for vectors) and a decode path in `src/codec.rs` plus clients.

### External client behaviour that depended on the `"error"` stream

Before Phase 0, the native server reported capability and execution failures as
`LivenFrame::Records(vec![Record { stream_name: "error", key: "error",
sequence_id: 0, timestamp: 0, value: "...": ... }])`. Anything that relied on
that must move to `LivenFrame::Err`:

- Native-wire clients that treated every `Records` frame as success and
  inspected `record.stream_name == "error"` to detect failure.
- Clients that rendered the message from the `"error"` record's `value`
  (including the `"SECURITY ERROR: ..."`, `"Execution error: ..."` and
  `"Parser error: ..."` prefixes).
- Client libraries (the Rust `LivenClient` already maps `Err` to
  `io::Error`) that implemented a `query()` returning `Vec<Record>` and
  scanned the result for a synthetic error record. The Rust client is
  unaffected; any Node/Python/Go client doing the same scan needs updating.
- Tests or tooling that asserted on `select 1` or another unparseable query
  returning `Ok(records)`: those queries now return an error. Two in-repo
  tests were updated to use `status()` and to assert `Err` explicitly.

REST is unchanged in status code and body (the machine code is now in
`x-liven-error-code`), and the WebSocket error object gained an optional
`code` field, so REST/WS consumers do not depend on the removed record.
