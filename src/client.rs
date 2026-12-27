use crate::codec::{LivenCodec, LivenFrame};
use crate::types::Record;
use futures_util::{SinkExt, StreamExt};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

/// Run one native query against a trusted plaintext loopback listener.
/// The auth-mode probe and query require two connections to the same server.
#[cfg(feature = "mcp")]
pub async fn mcp_query(
    address: &str,
    key: &str,
    query: &str,
) -> Result<serde_json::Value, &'static str> {
    const AUTH_ERROR: &str = "authentication failed";
    let address = address
        .parse::<std::net::SocketAddr>()
        .ok()
        .filter(|addr| addr.ip().is_loopback())
        .ok_or("expected a loopback socket address")?;
    if key.trim().is_empty() {
        return Err(AUTH_ERROR);
    }

    let connect = || async {
        let socket = TcpStream::connect(address)
            .await
            .map_err(|_| "connection failed")?;
        let codec = LivenCodec::new(true).with_max_frame_len(1024 * 1024);
        Ok::<_, &'static str>(Framed::new(socket, codec))
    };

    // Auth-disabled servers also acknowledge Connect. An unauthenticated
    // request must instead produce auth_required and closes that connection.
    {
        let mut probe = connect().await?;
        probe
            .send(LivenFrame::Query(String::new()))
            .await
            .map_err(|_| AUTH_ERROR)?;
        match probe.next().await {
            Some(Ok(LivenFrame::Err(message))) if message.starts_with("auth_required:") => {}
            _ => return Err(AUTH_ERROR),
        }
    }

    let mut framed = connect().await?;
    framed
        .send(LivenFrame::Connect {
            client_id: key.to_owned(),
            protocol_version: Some(1),
        })
        .await
        .map_err(|_| AUTH_ERROR)?;
    if !matches!(framed.next().await, Some(Ok(LivenFrame::Ok))) {
        return Err(AUTH_ERROR);
    }

    let mut client = LivenClient {
        framed: Some(framed),
    };
    let records = client.query(query).await.map_err(|_| "query failed")?;
    serde_json::to_value(records).map_err(|_| "invalid query result")
}

/// A single native connection. Use separate connections for concurrent requests
/// and for subscriptions. No automatic retry or reconnection is performed.
pub struct LivenClient<S = TcpStream> {
    framed: Option<Framed<S, LivenCodec>>,
}

/// A dedicated native subscription, consumed by polling one record at a time.
pub type RecordStream =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = io::Result<Record>> + Send + 'static>>;

impl LivenClient {
    /// Connect over plaintext TCP. Authenticate only if `addr` includes
    /// `?auth_key=…`. No local server configuration is loaded.
    pub async fn connect(addr: &str) -> io::Result<Self> {
        Self::connect_with_auth_mode(addr, "", "none").await
    }

    /// Connect over plaintext TCP and send `client_id` as the auth credential.
    /// An explicit `auth_key` in `addr` takes precedence.
    pub async fn connect_with_id(addr: &str, client_id: &str) -> io::Result<Self> {
        Self::connect_with_auth_mode(addr, client_id, "auth_key").await
    }

    /// Connects to a LIVEN server instance with an explicit client ID and security mode.
    pub async fn connect_with_auth_mode(
        addr: &str,
        client_id: &str,
        mode: &str,
    ) -> io::Result<Self> {
        if !matches!(mode, "none" | "auth_key") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected authentication mode none or auth_key",
            ));
        }
        let stripped_scheme = if addr.starts_with("liven://") {
            &addr["liven://".len()..]
        } else {
            addr
        };

        let mut clean_addr = stripped_scheme;
        let mut parsed_auth_key = None;

        if let Some(pos) = stripped_scheme.find('?') {
            clean_addr = &stripped_scheme[..pos];
            let query_str = &stripped_scheme[pos + 1..];
            for pair in query_str.split('&') {
                if let Some(("auth_key", key)) = pair.split_once('=') {
                    parsed_auth_key = Some(key);
                }
            }
        }

        let credential = parsed_auth_key.or((mode == "auth_key").then_some(client_id));
        if credential.is_some_and(|key| key.trim().is_empty()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "an authentication key is required",
            ));
        }
        let tcp_stream = TcpStream::connect(clean_addr).await?;
        tcp_stream.set_nodelay(true)?;

        // Wrap with our client-configured LivenCodec (is_client: true)
        let mut framed = Framed::new(tcp_stream, LivenCodec::new(true));

        if let Some(token_to_send) = credential {
            // 1. Send Connect frame containing the symmetric token and protocol version
            framed
                .send(LivenFrame::Connect {
                    client_id: token_to_send.to_owned(),
                    protocol_version: Some(1),
                })
                .await?;

            // 2. Expect Ok or Err frame
            match framed.next().await {
                Some(Ok(LivenFrame::Ok)) => {}
                Some(Ok(LivenFrame::Err(e))) => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("Authentication failed: {}", e),
                    ));
                }
                Some(Ok(other)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Expected Ok/Err frame, got: {:?}", other),
                    ));
                }
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Connection closed by server during symmetric handshake",
                    ));
                }
            }
        }

        Ok(Self {
            framed: Some(framed),
        })
    }

    /// Connect with verified TLS and optional client certificate authentication.
    /// `server_name` is the certificate identity, which may differ from `addr`.
    /// The native ZTNA listener requires a client certificate whose identity is
    /// provisioned on the server. No plaintext fallback or auth-key frame is sent.
    #[cfg(feature = "tls")]
    pub async fn connect_tls(
        addr: &str,
        server_name: tokio_rustls::rustls::pki_types::ServerName<'static>,
        roots: tokio_rustls::rustls::RootCertStore,
        identity: Option<TlsIdentity>,
    ) -> io::Result<LivenClient<tokio_rustls::client::TlsStream<TcpStream>>> {
        let builder = tokio_rustls::rustls::ClientConfig::builder().with_root_certificates(roots);
        let config = match identity {
            Some((certificates, key)) => builder
                .with_client_auth_cert(certificates, key)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?,
            None => builder.with_no_client_auth(),
        };
        let socket = TcpStream::connect(addr).await?;
        socket.set_nodelay(true)?;
        let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
        let socket = connector.connect(server_name, socket).await?;
        Ok(LivenClient {
            framed: Some(Framed::new(socket, LivenCodec::new(true))),
        })
    }
}

/// Client certificate chain (leaf first) and private key for native TLS.
#[cfg(feature = "tls")]
pub type TlsIdentity = (
    Vec<tokio_rustls::rustls::pki_types::CertificateDer<'static>>,
    tokio_rustls::rustls::pki_types::PrivateKeyDer<'static>,
);

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> LivenClient<S> {
    /// Extract the transport from a usable client. Panics if an interrupted
    /// or failed exchange has already closed it. Use [`Self::try_into_inner`]
    /// if the connection might have failed.
    pub fn into_inner(self) -> Framed<S, LivenCodec> {
        self.try_into_inner().expect("LivenDB connection is closed")
    }

    /// Extract the transport, or return `None` if the client has closed it.
    pub fn try_into_inner(self) -> Option<Framed<S, LivenCodec>> {
        self.framed
    }

    /// Submit a typed, non-streaming query.
    pub async fn run(&mut self, query: &crate::types::Query) -> io::Result<Vec<Record>> {
        if matches!(query, crate::types::Query::Listen { .. }) {
            return Err(streaming_query_error());
        }
        self.request(query.to_dsl_string()).await
    }

    // ── Convenience methods ────────────────────────────────────────────

    /// Insert a single record into a stream.
    pub async fn insert(
        &mut self,
        stream_name: &str,
        key: &str,
        value: serde_json::Value,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Insert {
            stream_name: stream_name.to_string(),
            key: key.to_string(),
            value,
        })
        .await
    }

    /// Upsert a record (insert or replace).
    pub async fn upsert(
        &mut self,
        stream_name: &str,
        key: &str,
        value: serde_json::Value,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Upsert {
            stream_name: stream_name.to_string(),
            key: key.to_string(),
            value,
        })
        .await
    }

    /// Update specific fields on an existing record (merge).
    pub async fn update(
        &mut self,
        stream_name: &str,
        key: &str,
        value: serde_json::Value,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Update {
            stream_name: stream_name.to_string(),
            key: key.to_string(),
            value,
        })
        .await
    }

    /// Delete a single record by key.
    pub async fn delete(&mut self, stream_name: &str, key: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::DeleteKey {
            stream_name: stream_name.to_string(),
            key: key.to_string(),
        })
        .await
    }

    /// Get a single record by key.
    pub async fn get(&mut self, stream_name: &str, key: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Get {
                key: key.to_string(),
            },
        ]))
        .await
    }

    /// Clear all records from a stream without removing it.
    pub async fn clear(&mut self, stream_name: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Empty {
            stream_name: stream_name.to_string(),
        })
        .await
    }

    /// Drop a stream and all its data.
    pub async fn drop_stream(&mut self, stream_name: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Drop {
            stream_name: stream_name.to_string(),
        })
        .await
    }

    /// Insert multiple records in one batch.
    pub async fn insert_many(
        &mut self,
        stream_name: &str,
        batch: Vec<(String, serde_json::Value)>,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::InsertBatch {
            stream_name: stream_name.to_string(),
            batch,
        })
        .await
    }

    /// Upsert multiple records in one batch.
    pub async fn upsert_many(
        &mut self,
        stream_name: &str,
        batch: Vec<(String, serde_json::Value)>,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::UpsertBatch {
            stream_name: stream_name.to_string(),
            batch,
        })
        .await
    }

    // ── Agent memory ──────────────────────────────────────────────────

    /// Store a memory and return the command record (`{"id": ...}`).
    pub async fn remember(
        &mut self,
        stream_name: &str,
        memory: crate::memory::NewMemory,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Remember {
            stream_name: stream_name.to_string(),
            value: memory.to_query_value(),
        })
        .await
    }

    /// Recall up to `k` memories closest in meaning to `query`.
    pub async fn recall(
        &mut self,
        stream_name: &str,
        query: &[f32],
        k: usize,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Recall {
                query: query.to_vec(),
                k,
            },
        ]))
        .await
    }

    /// Recall up to `k` matching memories, applying the filter during HNSW search.
    pub async fn recall_filtered(
        &mut self,
        stream_name: &str,
        query: &[f32],
        k: usize,
        filter: crate::query::Filter,
    ) -> io::Result<Vec<Record>> {
        self.run(
            &crate::query::Pipeline::from(stream_name)
                .recall_filtered(query.to_vec(), k, filter)
                .build(),
        )
        .await
    }

    /// Forget a memory by id, returning `{"id": ..., "forgotten": bool}`.
    pub async fn forget(&mut self, stream_name: &str, id: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Forget {
            stream_name: stream_name.to_string(),
            key: id.to_string(),
        })
        .await
    }

    /// Return every version of a memory stream's records.
    pub async fn history(&mut self, stream_name: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::History,
        ]))
        .await
    }

    /// List all streams.
    pub async fn streams(&mut self) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::ListStreams).await
    }

    /// Get server status.
    pub async fn status(&mut self) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Status).await
    }

    /// Explain the execution plan of a query without running it.
    pub async fn explain(&mut self, query: &crate::types::Query) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Explain {
            inner_query: Box::new(query.clone()),
        })
        .await
    }

    // ── Pipeline convenience methods ───────────────────────────────────

    /// Filter records in a stream by a condition.
    pub async fn filter(
        &mut self,
        stream_name: &str,
        filter: crate::query::Filter,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Filter {
                expr: filter.build(),
            },
        ]))
        .await
    }

    /// Limit the number of results from a stream.
    pub async fn limit(&mut self, stream_name: &str, count: usize) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Limit { count },
        ]))
        .await
    }

    /// Count records in a stream.
    pub async fn count(&mut self, stream_name: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Count,
        ]))
        .await
    }

    /// Sort records by a field.
    pub async fn sort(
        &mut self,
        stream_name: &str,
        field: &str,
        descending: bool,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Sort {
                field: field.to_string(),
                descending,
            },
        ]))
        .await
    }

    /// Paginate through results.
    pub async fn page(
        &mut self,
        stream_name: &str,
        page_number: usize,
        page_size: usize,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Page {
                page_number,
                page_size,
            },
        ]))
        .await
    }

    /// Project specific fields from a stream.
    pub async fn map(&mut self, stream_name: &str, fields: Vec<String>) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Map {
                projections: fields,
            },
        ]))
        .await
    }

    /// Time-windowed aggregation.
    pub async fn window(
        &mut self,
        stream_name: &str,
        duration_ms: u64,
        strategy: crate::types::AggregateStrategy,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Window {
                duration_ms,
                strategy,
            },
        ]))
        .await
    }

    /// Group records by a field with aggregations.
    pub async fn group(
        &mut self,
        stream_name: &str,
        field: &str,
        aggregations: Vec<String>,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Group {
                field: field.to_string(),
                aggregations,
            },
        ]))
        .await
    }

    /// Vector similarity search.
    pub async fn vector_filter(
        &mut self,
        stream_name: &str,
        field: &str,
        query_vector: Vec<i8>,
        threshold: f64,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::VectorFilter {
                field: field.to_string(),
                query_vector,
                threshold: ordered_float::OrderedFloat(threshold),
            },
        ]))
        .await
    }

    /// Top-k vector similarity search, ordering results best-first and adding a
    /// `_score` field to each returned record.
    pub async fn vector_search(
        &mut self,
        stream_name: &str,
        field: &str,
        query_vector: Vec<i8>,
        top_k: usize,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::VectorSearch {
                field: field.to_string(),
                query_vector,
                top_k,
            },
        ]))
        .await
    }

    /// Enrich records with a left join from another stream.
    pub async fn enrich(
        &mut self,
        stream_name: &str,
        source_stream: &str,
        join_key: &str,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Enrich {
                source_stream: source_stream.to_string(),
                join_key: join_key.to_string(),
            },
        ]))
        .await
    }

    /// Correlate events within a time window.
    pub async fn correlate(
        &mut self,
        stream_name: &str,
        source_stream: &str,
        join_key: &str,
        within_ms: u64,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Correlate {
                source_stream: source_stream.to_string(),
                join_key: join_key.to_string(),
                within_ms,
            },
        ]))
        .await
    }

    /// Chain (multi-hop join) across streams.
    pub async fn chain(
        &mut self,
        stream_name: &str,
        target_stream: &str,
        join_key: &str,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Chain {
                target_stream: target_stream.to_string(),
                join_key: join_key.to_string(),
            },
        ]))
        .await
    }

    /// Sequence (ordered event pattern detection) within a time window.
    pub async fn sequence(
        &mut self,
        stream_name: &str,
        steps: Vec<crate::query::Filter>,
        within_ms: u64,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Sequence {
                steps: steps.into_iter().map(|f| f.build()).collect(),
                within_ms,
            },
        ]))
        .await
    }

    /// Deduplicate records by a specific field.
    pub async fn distinct(&mut self, stream_name: &str, field: &str) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::Distinct {
                field: field.to_string(),
            },
        ]))
        .await
    }

    /// Cursor-based pagination.
    pub async fn page_cursor(
        &mut self,
        stream_name: &str,
        cursor: &str,
        page_size: usize,
    ) -> io::Result<Vec<Record>> {
        self.run(&crate::types::Query::Pipeline(vec![
            crate::types::PipelineStage::From {
                stream_name: stream_name.to_string(),
            },
            crate::types::PipelineStage::PageCursor {
                cursor: cursor.to_string(),
                page_size,
            },
        ]))
        .await
    }

    /// Pipeline update: filter then update matching records.
    pub async fn pipeline_update(
        &mut self,
        pipeline: crate::query::Pipeline,
        update_value: serde_json::Value,
    ) -> io::Result<Vec<Record>> {
        self.run(&pipeline.build_update(update_value)).await
    }

    /// Pipeline delete: filter then delete matching records.
    pub async fn pipeline_delete(
        &mut self,
        pipeline: crate::query::Pipeline,
    ) -> io::Result<Vec<Record>> {
        self.run(&pipeline.build_delete()).await
    }

    /// Submit an ordinary query. Streaming requests must use [`Self::listen`]
    /// or [`Self::subscribe`]. Cancelling an in-flight request closes the
    /// connection; a write may already have committed when its reply is lost.
    pub async fn query(&mut self, query_str: &str) -> io::Result<Vec<Record>> {
        if crate::parser::parse_tail_query(query_str).is_some()
            || (query_str.contains(".listen")
                && matches!(
                    crate::parser::parse_query(query_str),
                    Ok(crate::types::Query::Listen { .. })
                ))
        {
            return Err(streaming_query_error());
        }
        self.request(query_str.to_owned()).await
    }

    async fn request(&mut self, query: String) -> io::Result<Vec<Record>> {
        // Keep the transport in the future until the exchange finishes. If the
        // future is dropped, so is the transport, not just the pending reply.
        let mut framed = self.framed.take().ok_or_else(closed_connection)?;
        framed.send(LivenFrame::Query(query)).await?;
        match framed.next().await {
            Some(Ok(LivenFrame::Records(records))) => {
                self.framed = Some(framed);
                Ok(records)
            }
            Some(Ok(LivenFrame::Err(message))) => {
                self.framed = Some(framed);
                Err(io::Error::other(message))
            }
            Some(Ok(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected response frame from server",
            )),
            Some(Err(error)) => Err(error),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before the query response",
            )),
        }
    }

    fn tail_query(stream_name: &str, after_sequence: Option<u64>) -> String {
        let stream = serde_json::to_string(stream_name).unwrap_or_else(|_| "\"\"".to_string());
        match after_sequence {
            Some(sequence) => format!("tail({stream}, after({sequence}))"),
            None => format!("tail({stream})"),
        }
    }

    /// Initiates a real-time tail subscription query on a specific stream.
    pub async fn tail_stream(self, stream_name: &str, format: &str) -> io::Result<()> {
        self.tail_stream_query(Self::tail_query(stream_name, None), format)
            .await
    }

    /// Resumes a tail subscription after `after_sequence` from the durable log.
    pub async fn tail_stream_after(
        self,
        stream_name: &str,
        format: &str,
        after_sequence: u64,
    ) -> io::Result<()> {
        self.tail_stream_query(Self::tail_query(stream_name, Some(after_sequence)), format)
            .await
    }

    async fn tail_stream_query(mut self, query_str: String, format: &str) -> io::Result<()> {
        let mut framed = self.framed.take().ok_or_else(closed_connection)?;
        framed.send(LivenFrame::Query(query_str)).await?;

        while let Some(res) = framed.next().await {
            match res? {
                LivenFrame::Err(message) => {
                    return Err(io::Error::other(message));
                }
                LivenFrame::Records(records) => {
                    for record in records {
                        if format == "json" {
                            match serde_json::to_string(&record) {
                                Ok(json_str) => println!("{}", json_str),
                                Err(e) => eprintln!("Failed to serialize record to JSON: {}", e),
                            }
                        } else {
                            let val_str = match &record.value {
                                crate::types::DataValue::Null => "NULL".to_string(),
                                crate::types::DataValue::Bool(b) => b.to_string(),
                                crate::types::DataValue::Int(i) => i.to_string(),
                                crate::types::DataValue::UInt(u) => u.to_string(),
                                crate::types::DataValue::Float(f) => f.to_string(),
                                crate::types::DataValue::String(s) => s.clone(),
                                crate::types::DataValue::Binary(b) => {
                                    format!("<Binary: {} bytes>", b.len())
                                }
                                crate::types::DataValue::Array(arr) => format!("{:?}", arr),
                                crate::types::DataValue::Object(obj) => format!("{:?}", obj),
                                crate::types::DataValue::Vector(vec) => format!("{:?}", vec),
                            };
                            println!(
                                "\x1b[32m[tail]\x1b[0m \x1b[1mSeq:\x1b[0m #{} | \x1b[1mKey:\x1b[0m {} | \x1b[1mValue:\x1b[0m {}",
                                record.sequence_id, record.key, val_str
                            );
                        }
                    }
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Unexpected response frame during tail: {:?}", other),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Follow new events without an initial state scan or replay.
    /// Success means the request was sent, not that the server accepted it.
    pub async fn listen(self, stream_name: &str) -> io::Result<RecordStream> {
        self.listen_query(Self::tail_query(stream_name, None)).await
    }

    /// Replay retained events strictly after `after_sequence`, then follow live.
    /// Use the last fully processed sequence. Replay may fail or repeat events.
    pub async fn listen_after(
        self,
        stream_name: &str,
        after_sequence: u64,
    ) -> io::Result<RecordStream> {
        self.listen_query(Self::tail_query(stream_name, Some(after_sequence)))
            .await
    }

    /// Consume this connection to stream a pipeline built with
    /// `Pipeline::build_listen` (initial matching state, then live) or
    /// `Pipeline::build_listen_after` (retained replay, then live).
    /// The initial scan is not atomic. Only `from`, `filter`, `get`, and `map`
    /// are supported. There is no separate acceptance acknowledgement; setup
    /// errors arrive as stream items. Drop the stream to cancel.
    pub async fn subscribe(self, query: &crate::types::Query) -> io::Result<RecordStream> {
        if !matches!(query, crate::types::Query::Listen { .. }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a listen query",
            ));
        }
        self.listen_query(query.to_dsl_string()).await
    }

    async fn listen_query(mut self, query: String) -> io::Result<RecordStream> {
        let mut framed = self.framed.take().ok_or_else(closed_connection)?;
        framed.send(LivenFrame::Query(query)).await?;
        let state = Some((framed, Vec::new().into_iter()));
        let stream = futures_util::stream::unfold(state, |state| async move {
            let (mut framed, mut records) = state?;
            loop {
                if let Some(record) = records.next() {
                    return Some((Ok(record), Some((framed, records))));
                }
                let error = match framed.next().await {
                    Some(Ok(LivenFrame::Records(batch))) => {
                        records = batch.into_iter();
                        continue;
                    }
                    Some(Ok(LivenFrame::Err(message))) => io::Error::other(message),
                    Some(Ok(_)) => {
                        io::Error::new(io::ErrorKind::InvalidData, "unexpected subscription frame")
                    }
                    Some(Err(error)) => error,
                    None => return None,
                };
                return Some((Err(error), None));
            }
        });
        Ok(Box::pin(stream.fuse()))
    }
}

fn streaming_query_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "streaming queries require listen, listen_after, or subscribe",
    )
}

fn closed_connection() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "LivenDB connection is closed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{net::TcpListener, sync::oneshot};

    #[tokio::test]
    async fn cancelled_request_closes_connection_and_cannot_reuse_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (sent, mut received) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let mut wire = Framed::new(listener.accept().await.unwrap().0, LivenCodec::default());
            assert!(matches!(wire.next().await, Some(Ok(LivenFrame::Query(_)))));
            sent.send(()).unwrap();
            assert!(
                wire.next().await.is_none(),
                "cancelled client must close the socket"
            );
        });
        let mut client = LivenClient::connect(&address).await.unwrap();
        {
            let request = client.query("status()");
            tokio::pin!(request);
            tokio::select! {
                result = &mut request => panic!("unexpected response: {result:?}"),
                ready = &mut received => ready.unwrap(),
            }
        }
        assert_eq!(
            client.query("streams()").await.unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        tokio::time::timeout(std::time::Duration::from_secs(3), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn request_errors_preserve_wire_message_and_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let peer = tokio::spawn(async move {
            let mut wire = Framed::new(listener.accept().await.unwrap().0, LivenCodec::default());
            assert!(
                matches!(wire.next().await, Some(Ok(LivenFrame::Query(query))) if query == "invalid()")
            );
            wire.send(LivenFrame::Err("parse_error: invalid query".into()))
                .await
                .unwrap();
            assert!(
                matches!(wire.next().await, Some(Ok(LivenFrame::Query(query))) if query == "status()")
            );
            wire.send(LivenFrame::Records(vec![])).await.unwrap();
        });
        let mut client = LivenClient::connect(&address).await.unwrap();
        for query in [r#"tail("events")"#, r#"from("events") .listen(after(1))"#] {
            assert_eq!(
                client.query(query).await.unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let query = crate::query::Pipeline::from("events").build_listen();
        assert_eq!(
            client.run(&query).await.unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            client.query("invalid()").await.unwrap_err().to_string(),
            "parse_error: invalid query"
        );
        assert!(client.query("status()").await.unwrap().is_empty());
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn subscription_faults_yield_one_error_then_close() {
        use tokio::io::AsyncWriteExt;
        for fault in [
            Some(LivenFrame::Err(
                "subscription_error: subscriber lagged".into(),
            )),
            Some(LivenFrame::Ok),
            None,
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let peer = tokio::spawn(async move {
                let mut wire =
                    Framed::new(listener.accept().await.unwrap().0, LivenCodec::default());
                let expected = format!(r#"tail("events", after({}))"#, u64::MAX - 1);
                assert!(
                    matches!(wire.next().await, Some(Ok(LivenFrame::Query(query))) if query == expected)
                );
                wire.send(LivenFrame::Records(vec![Record {
                    sequence_id: u64::MAX,
                    timestamp: 0,
                    type_tag: 0,
                    flags: 0,
                    namespace: Vec::new(),
                    stream_name: "events".into(),
                    key: crate::storage::key::StreamKey::try_new("last").unwrap(),
                    value: crate::types::DataValue::Null,
                }]))
                .await
                .unwrap();
                match fault {
                    Some(frame) => wire.send(frame).await.unwrap(),
                    // A zero-length v1 frame is rejected by the shared decoder.
                    None => wire.get_mut().write_all(&[1, 0, 0, 0, 0]).await.unwrap(),
                }
                assert!(wire.next().await.is_none());
            });
            let client = LivenClient::connect(&address).await.unwrap();
            let mut records = client.listen_after("events", u64::MAX - 1).await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                assert_eq!(records.next().await.unwrap().unwrap().sequence_id, u64::MAX);
                assert!(matches!(records.next().await, Some(Err(_))));
                assert!(records.next().await.is_none());
                assert!(records.next().await.is_none());
                peer.await.unwrap();
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn invalid_auth_mode_is_rejected_before_connecting() {
        let error = LivenClient::connect_with_auth_mode("invalid address", "unused", "invalid")
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn client_does_not_load_server_configuration() {
        const CHILD: &str = "LIVEN_CLIENT_CONFIG_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = peer.local_addr().unwrap().to_string();
                let (client, accepted) = tokio::join!(LivenClient::connect(&addr), peer.accept());
                assert!(client.is_ok());
                assert!(accepted.is_ok());
                assert!(!std::path::Path::new("isolated/liven.key").exists());
            });
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("liven.toml"), "[storage]\ndata_directory = 'isolated'\n[security]\nmode = 'auth_key'\n[security.auth_key]\nallow_local_auto_generation = true\n").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "client::tests::client_does_not_load_server_configuration",
            ])
            .env_clear()
            .env(CHILD, "1")
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        assert!(!dir.path().join("isolated/liven.key").exists());
    }
}
