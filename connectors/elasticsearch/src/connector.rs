use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType as ArrowDataType, Schema};
use arrow::record_batch::RecordBatch;
use commons::api::arrow_convert::json_values_to_array;
use commons::api::connections::DataConnectionResource;
use commons::api::connector::CredentialsResolver;
use commons::api::connector::{DataReader, FlightConnector, Query, QueryOptions, QueryOutput};
use commons::api::errors::ConnectorError;
use commons::utils::config::ConnectorConfig;
use commons::utils::http::parse_http_or_https_uri;
use moka::future::Cache;

use crate::query::EsRequestInput;
use crate::types;

const KEY_URI: &str = "URI";
const KEY_USERNAME: &str = "USERNAME";
const KEY_PASSWORD: &str = "PASSWORD";
const KEY_API_KEY: &str = "API_KEY";
const KEY_CA_CERT: &str = "CA_CERT";

#[derive(Clone)]
struct EsClient {
    http: reqwest::Client,
    base_url: String,
    auth: EsAuth,
}

#[derive(Clone)]
enum EsAuth {
    None,
    Basic { username: String, password: String },
    ApiKey { encoded: String },
}

const PROVIDER: &str = "elasticsearch";

impl EsClient {
    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{}", self.base_url.trim_end_matches('/'), path);
        let mut req = self.http.request(method, &url);
        match &self.auth {
            EsAuth::None => {},
            EsAuth::Basic { username, password } => {
                req = req.basic_auth(username, Some(password));
            },
            EsAuth::ApiKey { encoded } => {
                req = req.header("Authorization", format!("ApiKey {encoded}"));
            },
        }
        req
    }

    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        self.request(reqwest::Method::GET, path)
    }

    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.request(reqwest::Method::POST, path)
    }

    fn delete(&self, path: &str) -> reqwest::RequestBuilder {
        self.request(reqwest::Method::DELETE, path)
    }
}

pub struct ElasticsearchConnector {
    clients: Cache<String, EsClient>,
    config: ConnectorConfig,
}

impl ElasticsearchConnector {
    pub fn new(cache_ttl: Duration, cache_idle: Duration, cache_max_capacity: u64, config: ConnectorConfig) -> Self {
        Self {
            clients: Cache::builder()
                .time_to_live(cache_ttl)
                .time_to_idle(cache_idle)
                .max_capacity(cache_max_capacity)
                .build(),
            config,
        }
    }
}

fn build_client(credentials: &HashMap<String, String>, config: ConnectorConfig) -> Result<EsClient, ConnectorError> {
    let base_url = credentials
        .get(KEY_URI)
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_URI}' credential is required")))?;
    let base_url = parse_http_or_https_uri(base_url, KEY_URI)?.to_string();

    let mut builder = reqwest::Client::builder()
        .connect_timeout(config.connection_timeout())
        .read_timeout(config.read_timeout())
        .timeout(config.request_timeout());

    if let Some(ca_pem) = credentials.get(KEY_CA_CERT) {
        builder = commons::utils::tls::add_root_certificates(builder, ca_pem)?;
    }

    let http = builder
        .build()
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to build HTTP client: {e}")))?;

    let auth = if let Some(encoded) = credentials.get(KEY_API_KEY) {
        EsAuth::ApiKey {
            encoded: encoded.clone(),
        }
    } else if let (Some(username), Some(password)) = (credentials.get(KEY_USERNAME), credentials.get(KEY_PASSWORD)) {
        EsAuth::Basic {
            username: username.clone(),
            password: password.clone(),
        }
    } else {
        EsAuth::None
    };

    Ok(EsClient { http, base_url, auth })
}

#[async_trait::async_trait]
impl FlightConnector for ElasticsearchConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "Elasticsearch connector".to_string()
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        connection.id = %data_connection.metadata.id,
        )
    )]
    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        let cache_key = data_connection.metadata.id.clone();

        let client = self
            .clients
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;
                build_client(&credentials, self.config.clone())
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        let default_index = data_connection.resource.properties.get("index").cloned();

        Ok(Arc::new(ElasticsearchReader { client, default_index }))
    }
}

pub struct ElasticsearchReader {
    client: EsClient,
    default_index: Option<String>,
}

#[async_trait::async_trait]
impl DataReader for ElasticsearchReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let request = EsRequestInput::parse(query)?;
        let index = request.resolve_index(self.default_index.as_deref())?;

        let response = self
            .client
            .get(&format!("/{}/_mapping", index))
            .send()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("Failed to get mapping: {e}")))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(ConnectorError::ConnectionError(format!(
                "Mapping request failed (HTTP {status}): {body}"
            )));
        }

        let mapping_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("Failed to parse mapping response: {e}")))?;

        let mapping_fields = types::parse_mapping(&mapping_json);

        if mapping_fields.is_empty() {
            return Err(ConnectorError::NoDataError);
        }

        let schema = types::mapping_fields_to_schema(&mapping_fields);
        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(schema))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, query: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let request = EsRequestInput::parse(&query.query)?;
        let index = request.resolve_index(self.default_index.as_deref())?;
        let schema = query.schema.clone();
        let batch_size = options.batch_size as u64;
        let total_limit = request.size;
        let client = self.client.clone();

        let stream = async_stream::try_stream! {
            let pit_response: serde_json::Value = client
                .post(&format!("/{}/_pit?keep_alive=5m", index))
                .send()
                .await
                .map_err(|e| ConnectorError::ConnectionError(format!("Failed to open PIT: {e}")))?
                .json()
                .await
                .map_err(|e| ConnectorError::ConnectionError(format!("Failed to parse PIT response: {e}")))?;

            let pit_id = pit_response
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| ConnectorError::ConnectionError("PIT response missing 'id'".to_string()))?
                .to_string();

            let mut search_after: Option<serde_json::Value> = None;
            let mut pit = PitGuard { client: client.clone(), id: Some(pit_id) };
            let mut total_fetched: u64 = 0;
            let mut loop_error: Option<ConnectorError> = None;

            loop {
                let remaining = total_limit.map(|limit| limit.saturating_sub(total_fetched));
                if remaining == Some(0) {
                    break;
                }

                let page_size = match remaining {
                    Some(r) => r.min(batch_size),
                    None => batch_size,
                };

                let body = request.build_pit_search_body(pit.id(), page_size, search_after.as_ref());

                let response_json = match fetch_search_page(&client, body).await {
                    Ok(v) => v,
                    Err(e) => { loop_error = Some(e); break; }
                };

                if let Some(new_pit_id) = response_json.get("pit_id").and_then(|v| v.as_str()) {
                    pit.id = Some(new_pit_id.to_string());
                }

                let hits = response_json
                    .get("hits")
                    .and_then(|h| h.get("hits"))
                    .and_then(|h| h.as_array());

                let Some(hits) = hits else { break };

                if hits.is_empty() {
                    break;
                }

                let num_hits = hits.len() as u64;
                match hits_to_record_batch(&schema, hits) {
                    Ok(batch) => yield batch,
                    Err(e) => { loop_error = Some(e); break; }
                }

                total_fetched += num_hits;

                search_after = hits.last().and_then(|h| h.get("sort").cloned());
                if search_after.is_none() {
                    break;
                }

                if num_hits < page_size {
                    break;
                }
            }

            pit.close().await;

            if let Some(e) = loop_error {
                Err(e)?;
            }
        };

        Ok(Box::pin(stream))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        let response = self
            .client
            .get("/")
            .send()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("Connection test failed: {e}")))?;

        if !response.status().is_success() {
            return Err(ConnectorError::ConnectionError(format!(
                "Elasticsearch returned HTTP {}",
                response.status()
            )));
        }

        Ok(())
    }
}

async fn fetch_search_page(client: &EsClient, body: serde_json::Value) -> Result<serde_json::Value, ConnectorError> {
    let response = client
        .post("/_search")
        .json(&body)
        .send()
        .await
        .map_err(|e| ConnectorError::ConnectionError(format!("Search failed: {e}")))?;
    let status = response.status();
    let json: serde_json::Value = response
        .json()
        .await
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to parse search response: {e}")))?;
    if !status.is_success() {
        let reason = json
            .get("error")
            .and_then(|e| e.get("reason"))
            .and_then(|r| r.as_str())
            .unwrap_or("unknown error");
        return Err(ConnectorError::SQLError(format!(
            "Search failed (HTTP {status}): {reason}"
        )));
    }
    Ok(json)
}

// try_stream! runs no cleanup when its consumer drops it mid-stream, e.g. on
// a Flight idle timeout. Without this, the PIT stays open until keep_alive.
struct PitGuard {
    client: EsClient,
    id: Option<String>,
}

impl PitGuard {
    fn id(&self) -> &str {
        self.id.as_deref().unwrap_or_default()
    }

    async fn close(mut self) {
        // Clear the id only after the DELETE completes, so a cancellation
        // mid-request still lets Drop close the PIT.
        if let Some(id) = self.id.clone() {
            close_pit(&self.client, &id).await;
            self.id = None;
        }
    }
}

impl Drop for PitGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let client = self.client.clone();
            runtime.spawn(async move { close_pit(&client, &id).await });
        }
    }
}

const PIT_CLOSE_ATTEMPTS: u32 = 3;

async fn close_pit(client: &EsClient, pit_id: &str) {
    let mut attempt = 1;
    loop {
        match try_close_pit(client, pit_id).await {
            Ok(()) => return,
            Err(PitCloseError::Retryable(e)) if attempt < PIT_CLOSE_ATTEMPTS => {
                tracing::warn!(attempt, "Failed to close PIT, retrying: {e}");
                tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt))).await;
                attempt += 1;
            },
            Err(PitCloseError::Retryable(e) | PitCloseError::Permanent(e)) => {
                tracing::error!("Failed to close PIT: {e}");
                return;
            },
        }
    }
}

enum PitCloseError {
    Retryable(String),
    Permanent(String),
}

async fn try_close_pit(client: &EsClient, pit_id: &str) -> Result<(), PitCloseError> {
    let response = client
        .delete("/_pit")
        .json(&serde_json::json!({ "id": pit_id }))
        .send()
        .await
        .map_err(|e| PitCloseError::Retryable(e.to_string()))?;
    let status = response.status();
    // 404: the PIT already expired or was closed, so nothing is left to free.
    if status == reqwest::StatusCode::NOT_FOUND {
        return Ok(());
    }
    let body = response.text().await;
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return Err(PitCloseError::Retryable(format!(
            "HTTP {status}: {}",
            body.unwrap_or_default()
        )));
    }
    if !status.is_success() {
        return Err(PitCloseError::Permanent(format!(
            "HTTP {status}: {}",
            body.unwrap_or_default()
        )));
    }
    let body = body.map_err(|e| PitCloseError::Retryable(format!("failed to read the response: {e}")))?;
    let succeeded = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|json| json.get("succeeded").and_then(serde_json::Value::as_bool));
    if succeeded != Some(true) {
        return Err(PitCloseError::Retryable(format!("close not confirmed: {body}")));
    }
    Ok(())
}

fn hits_to_record_batch(schema: &Arc<Schema>, hits: &[serde_json::Value]) -> Result<RecordBatch, ConnectorError> {
    let arrays: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| extract_column_from_hits(field.name(), field.data_type(), hits))
        .collect::<Result<_, _>>()?;

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| ConnectorError::SQLError(e.to_string()))
}

fn extract_column_from_hits(
    field_path: &str,
    data_type: &ArrowDataType,
    hits: &[serde_json::Value],
) -> Result<ArrayRef, ConnectorError> {
    let values: Vec<Option<&serde_json::Value>> = hits
        .iter()
        .map(|hit| {
            let source = hit.get("_source")?;
            resolve_path(source, field_path)
        })
        .collect();

    json_values_to_array(field_path, data_type, &values)
}

fn resolve_path<'a>(value: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array, StringArray, TimestampMillisecondArray};
    use arrow::datatypes::{Field, TimeUnit};
    use futures::StreamExt;

    #[test]
    fn test_connector_provider() {
        let connector = ElasticsearchConnector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.provider(), "elasticsearch");
    }

    async fn spawn_pit_stub() -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        spawn_stub(|request| {
            let body = match request {
                "POST /DCH/_PIT?KEEP_ALIVE=5M" => serde_json::json!({"id": "pit-1"}),
                "POST /_SEARCH" => serde_json::json!({"hits": {"hits": [
                    {"_source": {"name": "a"}, "sort": [1]},
                    {"_source": {"name": "b"}, "sort": [2]}
                ]}}),
                _ => serde_json::json!({}),
            };
            (200, body.to_string())
        })
        .await
    }

    async fn spawn_stub(
        respond: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
    ) -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let respond = Arc::new(respond);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (requests, received) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let requests = requests.clone();
                let respond = Arc::clone(&respond);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let header_end = loop {
                        let n = tcp.read(&mut chunk).await.unwrap();
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_ascii_lowercase();
                    let body_len: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .map_or(0, |value| value.trim().parse().unwrap());
                    while buf.len() < header_end + body_len {
                        let n = tcp.read(&mut chunk).await.unwrap();
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let request = head.lines().next().unwrap().rsplit_once(' ').unwrap().0.to_uppercase();
                    let (status, body) = respond(&request);
                    requests.send(request).unwrap();
                    let response = format!(
                        "HTTP/1.1 {status} STUB\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    tcp.write_all(response.as_bytes()).await.unwrap();
                });
            }
        });
        (format!("http://{addr}"), received)
    }

    #[tokio::test]
    async fn dropping_a_tabular_stream_mid_read_closes_its_pit() {
        let (uri, mut requests) = spawn_pit_stub().await;
        let creds = HashMap::from([(KEY_URI.to_string(), uri)]);
        let reader = ElasticsearchReader {
            client: build_client(&creds, ConnectorConfig::default()).unwrap(),
            default_index: None,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("name", ArrowDataType::Utf8, true)]));
        let query = Arc::new(Query::new(
            r#"{"index": "dch", "query": {"match_all": {}}}"#.to_string(),
            schema,
        ));
        let mut stream = reader
            .read_tabular(query, &QueryOptions { batch_size: 2 })
            .await
            .unwrap();

        assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 2);
        assert_eq!(requests.recv().await.unwrap(), "POST /DCH/_PIT?KEEP_ALIVE=5M");
        assert_eq!(requests.recv().await.unwrap(), "POST /_SEARCH");
        drop(stream);
        let closed = tokio::time::timeout(Duration::from_secs(5), requests.recv()).await;
        assert_eq!(closed.unwrap().unwrap(), "DELETE /_PIT");
    }

    #[tokio::test]
    async fn cancelling_pit_close_mid_request_still_closes_the_pit() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let (requests, mut received) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let requests = requests.clone();
                tokio::spawn(async move {
                    let mut chunk = [0u8; 4096];
                    let n = tcp.read(&mut chunk).await.unwrap();
                    let head = String::from_utf8_lossy(&chunk[..n]).to_string();
                    requests
                        .send(head.split(' ').take(2).collect::<Vec<_>>().join(" "))
                        .unwrap();
                    std::future::pending::<()>().await;
                });
            }
        });
        let creds = HashMap::from([(KEY_URI.to_string(), uri)]);
        let pit = PitGuard {
            client: build_client(&creds, ConnectorConfig::default()).unwrap(),
            id: Some("pit-1".to_string()),
        };

        tokio::select! {
            () = pit.close() => panic!("the stub never answers the DELETE"),
            first = received.recv() => assert_eq!(first.unwrap(), "DELETE /_pit"),
        }
        let retried = tokio::time::timeout(Duration::from_secs(5), received.recv()).await;
        assert_eq!(retried.unwrap().unwrap(), "DELETE /_pit");
    }

    async fn close_pit_against(responses: Vec<(u16, &'static str)>) -> Vec<String> {
        let responses = std::sync::Mutex::new(responses.into_iter());
        let (uri, mut requests) = spawn_stub(move |_| {
            let (status, body) = responses
                .lock()
                .unwrap()
                .next()
                .unwrap_or((200, r#"{"succeeded":true}"#));
            (status, body.to_string())
        })
        .await;
        let client = build_client(&HashMap::from([(KEY_URI.to_string(), uri)]), ConnectorConfig::default()).unwrap();
        close_pit(&client, "pit-1").await;
        drop(client);
        let mut seen = Vec::new();
        while let Ok(request) = requests.try_recv() {
            seen.push(request);
        }
        seen
    }

    #[tokio::test]
    async fn close_pit_retries_transient_failures() {
        let seen = close_pit_against(vec![
            (503, r#"{"error":"unavailable"}"#),
            (429, r#"{"error":"too many requests"}"#),
            (200, r#"{"succeeded":true,"num_freed":1}"#),
        ])
        .await;
        assert_eq!(seen, ["DELETE /_PIT"; 3]);
    }

    #[tokio::test]
    async fn close_pit_retries_when_not_all_contexts_are_freed() {
        let seen = close_pit_against(vec![
            (200, r#"{"succeeded":false,"num_freed":0}"#),
            (200, r#"{"succeeded":true,"num_freed":1}"#),
        ])
        .await;
        assert_eq!(seen, ["DELETE /_PIT"; 2]);
    }

    #[tokio::test]
    async fn close_pit_retries_unconfirmed_success() {
        let seen = close_pit_against(vec![
            (200, "{}"),
            (200, "not json"),
            (200, r#"{"succeeded":true,"num_freed":1}"#),
        ])
        .await;
        assert_eq!(seen, ["DELETE /_PIT"; 3]);
    }

    #[tokio::test]
    async fn close_pit_retries_truncated_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for body in [r#"{"succ"#, r#"{"succeeded":true}"#] {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let _ = tcp.read(&mut [0u8; 4096]).await.unwrap();
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: 18\r\nConnection: close\r\n\r\n{body}");
                tcp.write_all(head.as_bytes()).await.unwrap();
            }
        });
        let client = build_client(&HashMap::from([(KEY_URI.to_string(), uri)]), ConnectorConfig::default()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), close_pit(&client, "pit-1"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn close_pit_gives_up_after_bounded_attempts() {
        let seen = close_pit_against(vec![(500, "{}"); 5]).await;
        assert_eq!(seen.len(), PIT_CLOSE_ATTEMPTS as usize);
    }

    #[tokio::test]
    async fn close_pit_does_not_retry_missing_or_rejected_pits() {
        assert_eq!(
            close_pit_against(vec![(404, r#"{"succeeded":true,"num_freed":0}"#)])
                .await
                .len(),
            1
        );
        assert_eq!(close_pit_against(vec![(400, r#"{"error":"bad id"}"#)]).await.len(), 1);
    }

    #[test]
    fn test_build_client_accepts_https_uri() {
        let creds = HashMap::from([(
            KEY_URI.to_string(),
            "https://elasticsearch.example.com:9200".to_string(),
        )]);
        let client = build_client(&creds, ConnectorConfig::default()).unwrap();

        assert_eq!(client.base_url, "https://elasticsearch.example.com:9200/");
    }

    #[test]
    fn test_build_client_accepts_http_uri() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://elasticsearch.example.com:9200".to_string())]);
        let client = build_client(&creds, ConnectorConfig::default()).unwrap();

        assert_eq!(client.base_url, "http://elasticsearch.example.com:9200/");
    }

    #[test]
    fn test_build_client_rejects_uri_without_scheme() {
        let creds = HashMap::from([(KEY_URI.to_string(), "elasticsearch.example.com:9200".to_string())]);
        let error = build_client(&creds, ConnectorConfig::default())
            .map(|_| ())
            .unwrap_err();

        assert!(error.message().contains("must use http:// or https://"), "{error}");
    }

    #[test]
    fn test_build_client_rejects_malformed_uri() {
        let creds = HashMap::from([(KEY_URI.to_string(), "https://".to_string())]);
        let error = build_client(&creds, ConnectorConfig::default())
            .map(|_| ())
            .unwrap_err();

        assert!(error.message().contains("Invalid 'URI' credential"), "{error}");
    }

    /// `CA_CERT` may be a PEM bundle (intermediate plus root, or service CA plus
    /// ingress CA). The client must trust every certificate in it, not only the
    /// first one.
    #[tokio::test]
    async fn test_build_client_trusts_every_ca_in_bundle() {
        let server = test_support::spawn_https_server_issued_by_second_ca().await;
        let creds = HashMap::from([
            (KEY_URI.to_string(), server.url.clone()),
            (KEY_CA_CERT.to_string(), server.ca_bundle_pem),
        ]);
        let client = build_client(&creds, ConnectorConfig::default()).unwrap();

        let response = client
            .get("/")
            .send()
            .await
            .expect("server issued by the second CA in CA_CERT must be trusted");
        assert!(response.status().is_success(), "status: {}", response.status());
    }

    #[test]
    fn test_resolve_path_simple() {
        let val = serde_json::json!({"name": "Alice"});
        assert_eq!(resolve_path(&val, "name").unwrap(), "Alice");
    }

    #[test]
    fn test_resolve_path_nested() {
        let val = serde_json::json!({"user": {"name": "Alice", "age": 30}});
        assert_eq!(resolve_path(&val, "user.name").unwrap(), "Alice");
        assert_eq!(resolve_path(&val, "user.age").unwrap(), 30);
    }

    #[test]
    fn test_resolve_path_missing() {
        let val = serde_json::json!({"name": "Alice"});
        assert!(resolve_path(&val, "missing").is_none());
        assert!(resolve_path(&val, "a.b.c").is_none());
    }

    #[test]
    fn test_hits_to_record_batch_timestamp() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "created_at",
            ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        )]));
        let hits = vec![
            serde_json::json!({"_source": {"created_at": 1700000000000_i64}}),
            serde_json::json!({"_source": {"created_at": "2023-11-14T22:13:20.000Z"}}),
            serde_json::json!({"_source": {}}),
        ];
        let batch = hits_to_record_batch(&schema, &hits).unwrap();
        let ts_arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ts_arr.value(0), 1700000000000);
        assert_eq!(ts_arr.value(1), 1700000000000);
        assert!(ts_arr.is_null(2));
    }

    #[test]
    fn test_hits_to_record_batch_timestamp_invalid() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "created_at",
            ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        )]));
        let hits = vec![serde_json::json!({"_source": {"created_at": "not-a-date"}})];
        let err = hits_to_record_batch(&schema, &hits).unwrap_err();
        assert!(
            matches!(err, ConnectorError::SQLError(_)),
            "should be SQLError: {}",
            err
        );
    }

    #[test]
    fn test_hits_to_record_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("title", ArrowDataType::Utf8, true),
            Field::new("count", ArrowDataType::Int64, true),
        ]));
        let hits = vec![
            serde_json::json!({"_source": {"title": "hello", "count": 10}}),
            serde_json::json!({"_source": {"title": "world", "count": 20}}),
        ];
        let batch = hits_to_record_batch(&schema, &hits).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 2);

        let title_arr = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(title_arr.value(0), "hello");
        assert_eq!(title_arr.value(1), "world");

        let count_arr = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(count_arr.value(0), 10);
        assert_eq!(count_arr.value(1), 20);
    }

    #[test]
    fn test_hits_to_record_batch_nested() {
        let schema = Arc::new(Schema::new(vec![Field::new("user.name", ArrowDataType::Utf8, true)]));
        let hits = vec![
            serde_json::json!({"_source": {"user": {"name": "Alice"}}}),
            serde_json::json!({"_source": {"user": {"name": "Bob"}}}),
        ];
        let batch = hits_to_record_batch(&schema, &hits).unwrap();
        let name_arr = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(name_arr.value(0), "Alice");
        assert_eq!(name_arr.value(1), "Bob");
    }

    #[test]
    fn test_hits_to_record_batch_null_fields() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("title", ArrowDataType::Utf8, true),
            Field::new("missing", ArrowDataType::Utf8, true),
        ]));
        let hits = vec![serde_json::json!({"_source": {"title": "hello"}})];
        let batch = hits_to_record_batch(&schema, &hits).unwrap();
        assert_eq!(batch.num_rows(), 1);

        let missing_arr = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(missing_arr.is_null(0));
    }

    #[test]
    fn test_hits_to_record_batch_int8_overflow_propagates() {
        let schema = Arc::new(Schema::new(vec![Field::new("score", ArrowDataType::Int8, true)]));
        let hits = vec![serde_json::json!({"_source": {"score": 300}})];
        let err = hits_to_record_batch(&schema, &hits).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("score"), "should name the field: {msg}");
        assert!(msg.contains("300"), "should include the value: {msg}");
    }
}
