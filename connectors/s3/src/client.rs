//! A minimal S3 client covering the three operations this connector needs:
//! `HEAD` for object size, ranged `GET` for reads, and `ListObjectsV2` for
//! discovery.
//!
//! Requests are addressed path-style (`{endpoint}/{bucket}/{key}`), which is
//! what S3-compatible stores such as MinIO and SeaweedFS expect and what AWS
//! still accepts.

use std::time::Duration;

use commons::api::errors::ConnectorError;
use futures::{StreamExt, TryStreamExt};
use reqwest::header::{CONTENT_LENGTH, HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
use url::Url;

use crate::error::{Regions, ResponseBody, map_response_error};
use crate::signing::{Credentials, EMPTY_PAYLOAD_SHA256, Request, SigV4Signer, uri_encode};

/// Sent by AWS on region-mismatch refusals, including the bodiless 400 a
/// `HEAD` gets, where it is the only clue to what went wrong.
const BUCKET_REGION_HEADER: &str = "x-amz-bucket-region";

pub struct S3ClientConfig {
    pub bucket: String,
    pub region: String,
    /// Defaults to the regional AWS endpoint when absent.
    pub endpoint: Option<String>,
    pub credentials: Credentials,
    pub ca_cert: Option<String>,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub content_length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectEntry {
    pub key: String,
    pub size: u64,
}

pub struct S3Client {
    http: reqwest::Client,
    endpoint: Url,
    endpoint_region: Option<String>,
    bucket: String,
    signer: SigV4Signer,
}

/// Written out rather than derived so the signer, which holds the secret
/// access key and any session token, cannot reach a log through it.
impl std::fmt::Debug for S3Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Client")
            .field("endpoint", &self.endpoint.as_str())
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl S3Client {
    pub fn new(config: S3ClientConfig) -> Result<Self, ConnectorError> {
        let endpoint = resolve_endpoint(config.endpoint.as_deref(), &config.region)?;

        let mut builder = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .read_timeout(config.read_timeout)
            .redirect(reqwest::redirect::Policy::none())
            // Stated rather than inherited from the TLS backend, so the
            // connector's own floor is readable here.
            .min_tls_version(reqwest::tls::Version::TLS_1_2);
        if let Some(ca_cert) = &config.ca_cert {
            builder = commons::utils::tls::add_root_certificates(builder, ca_cert)?;
        }
        let http = builder
            .build()
            .map_err(|e| ConnectorError::ConfigError(format!("failed to configure the S3 client: {e}")))?;

        Ok(Self {
            http,
            endpoint_region: region_from_endpoint(endpoint.as_str()),
            endpoint,
            bucket: config.bucket,
            signer: SigV4Signer::new(config.credentials, config.region),
        })
    }

    /// Object size, via `HEAD`.
    pub async fn head(&self, key: &str) -> Result<ObjectMeta, ConnectorError> {
        let url = self.object_url(key)?;
        let response = self
            .send("HEAD", &url, &[], ErrorContext::new("Cannot read", Some(key)))
            .await?;

        // `Response::content_length` reports `None` on a bodiless HEAD under
        // some backends, so the header is read directly.
        let content_length = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| ConnectorError::IOError(format!("'{key}' response carried no usable Content-Length")))?;

        Ok(ObjectMeta { content_length })
    }

    /// Reads an object, optionally a byte range of it. The body is left
    /// unread so the caller can stream it.
    pub async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<reqwest::Response, ConnectorError> {
        let url = self.object_url(key)?;
        let headers = match range {
            Some(range) => vec![("range", range.to_header())],
            None => Vec::new(),
        };
        self.send("GET", &url, &headers, ErrorContext::new("Failed to read", Some(key)))
            .await
    }

    /// Reads an object as a stream of chunks. CSV and JSON Lines are decoded
    /// incrementally, so they never need the whole object resident.
    pub async fn get_stream(&self, key: &str) -> Result<format_readers::ByteStream, ConnectorError> {
        let response = self.get(key, None).await?;
        let key = key.to_string();
        Ok(response
            .bytes_stream()
            .map_err(move |e| {
                tracing::error!(path = key, error = %e, "S3 stream read error");
                ConnectorError::IOError(format!("Stream read error for '{key}'"))
            })
            .boxed())
    }

    /// Reads a byte range in full. Parquet needs the bytes in hand rather
    /// than as a stream, since it seeks around the file.
    pub async fn get_range(&self, key: &str, range: ByteRange) -> Result<bytes::Bytes, ConnectorError> {
        let response = self.get(key, Some(range)).await?;
        response.bytes().await.map_err(|e| {
            tracing::error!(path = key, error = %e, "failed to read the S3 response body");
            ConnectorError::IOError(format!("Failed to read '{key}'"))
        })
    }

    /// Confirms the credentials are accepted and the bucket is reachable,
    /// with a listing capped at zero keys so the cost does not depend on how
    /// much the bucket holds.
    pub async fn check(&self) -> Result<(), ConnectorError> {
        let url = self.list_url("", None, Some(0))?;
        self.send("GET", &url, &[], ErrorContext::new("S3 connection check failed", None))
            .await?;
        Ok(())
    }

    /// Every key under `prefix`, following continuation tokens to the end.
    /// Listing is recursive: no delimiter is sent, so keys are returned flat
    /// rather than rolled up into common prefixes.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectEntry>, ConnectorError> {
        let mut entries = Vec::new();
        let mut continuation: Option<String> = None;

        loop {
            let url = self.list_url(prefix, continuation.as_deref(), None)?;
            let response = self
                .send(
                    "GET",
                    &url,
                    &[],
                    ErrorContext::new("failed to list S3 objects", non_empty(prefix)),
                )
                .await?;
            let body = read_body(response, non_empty(prefix)).await?;

            let parsed: ListBucketResult = quick_xml::de::from_str(&body).map_err(|e| {
                tracing::error!(error = %e, "failed to parse the ListObjectsV2 response");
                ConnectorError::IOError("the S3 listing response was not valid XML".to_string())
            })?;

            entries.extend(parsed.contents.into_iter().map(|c| ObjectEntry {
                key: c.key,
                size: c.size,
            }));

            // A truncated page without a token would loop forever; S3 always
            // sends one, so treat its absence as the end of the listing.
            match parsed.next_continuation_token {
                Some(token) if parsed.is_truncated => continuation = Some(token),
                _ => return Ok(entries),
            }
        }
    }

    async fn send(
        &self,
        method: &str,
        url: &Url,
        headers: &[(&str, String)],
        on_error: ErrorContext<'_>,
    ) -> Result<reqwest::Response, ConnectorError> {
        let ErrorContext { context, path } = on_error;

        let signed = self.signer.sign(Request {
            method,
            url,
            headers,
            payload_hash: EMPTY_PAYLOAD_SHA256,
            timestamp: chrono::Utc::now(),
        })?;

        let mut header_map = HeaderMap::with_capacity(signed.len());
        for (name, value) in &signed {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|e| ConnectorError::ConfigError(format!("invalid header name '{name}': {e}")))?;
            let value = HeaderValue::from_str(value)
                .map_err(|e| ConnectorError::ConfigError(format!("invalid value for header '{name}': {e}")))?;
            header_map.insert(name, value);
        }

        let method = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|e| ConnectorError::ConfigError(format!("invalid HTTP method '{method}': {e}")))?;
        let is_head = method == reqwest::Method::HEAD;
        let response = self
            .http
            .request(method, url.clone())
            .headers(header_map)
            .send()
            .await
            .map_err(|e| {
                // The raw error carries the request URI; only the log sees it.
                tracing::error!(path, error = %e, "{context}");
                ConnectorError::ConnectionError(format!("{context}: the S3 endpoint is unreachable"))
            })?;

        let status = response.status();
        if !status.is_success() {
            let bucket_region = response
                .headers()
                .get(BUCKET_REGION_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let text = if is_head {
                None
            } else {
                response
                    .text()
                    .await
                    .inspect_err(|e| tracing::warn!(path, error = %e, "failed to read the S3 error response body"))
                    .ok()
            };
            let body = match (is_head, text.as_deref()) {
                (true, _) => ResponseBody::Head,
                (false, Some(text)) => ResponseBody::Text(text),
                (false, None) => ResponseBody::Unreadable,
            };
            return Err(map_response_error(
                status.as_u16(),
                body,
                Regions {
                    signed: self.signer.region(),
                    bucket: bucket_region.as_deref(),
                    endpoint: self.endpoint_region.as_deref(),
                },
                context,
                path,
            ));
        }
        Ok(response)
    }

    fn object_url(&self, key: &str) -> Result<Url, ConnectorError> {
        // Parsed from a string rather than assembled with `Url::set_path`, so
        // the AWS encoding applied here survives verbatim into the signature.
        parse_url(&format!(
            "{}/{}/{}",
            self.endpoint.as_str().trim_end_matches('/'),
            uri_encode(&self.bucket, true),
            uri_encode(key, false),
        ))
    }

    fn list_url(&self, prefix: &str, continuation: Option<&str>, max_keys: Option<u32>) -> Result<Url, ConnectorError> {
        let mut params = vec![("list-type".to_string(), "2".to_string())];
        if !prefix.is_empty() {
            params.push(("prefix".to_string(), prefix.to_string()));
        }
        if let Some(token) = continuation {
            params.push(("continuation-token".to_string(), token.to_string()));
        }
        if let Some(max_keys) = max_keys {
            params.push(("max-keys".to_string(), max_keys.to_string()));
        }

        // Encoded with AWS's rules rather than `query_pairs_mut`, which uses
        // form encoding and would render a space as `+` where the signature
        // expects `%20`.
        let query = params
            .iter()
            .map(|(name, value)| format!("{}={}", uri_encode(name, true), uri_encode(value, true)))
            .collect::<Vec<_>>()
            .join("&");

        parse_url(&format!(
            "{}/{}?{query}",
            self.endpoint.as_str().trim_end_matches('/'),
            uri_encode(&self.bucket, true),
        ))
    }
}

/// What to say if a request fails: `context` describes the operation and
/// `path` names the object or prefix it targeted, when there is one.
struct ErrorContext<'a> {
    context: &'a str,
    path: Option<&'a str>,
}

impl<'a> ErrorContext<'a> {
    fn new(context: &'a str, path: Option<&'a str>) -> Self {
        Self { context, path }
    }
}

/// A byte range for a partial read, as `Range: bytes=…`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=start-end`, with an inclusive end. `None` reads to the end of
    /// the object.
    Offset { start: u64, end: Option<u64> },
    /// `bytes=-n`, the last `n` bytes. Reading a Parquet footer without
    /// knowing the object length needs this form.
    Suffix(u64),
}

impl ByteRange {
    pub fn new(start: u64, end: Option<u64>) -> Self {
        Self::Offset { start, end }
    }

    pub fn suffix(length: u64) -> Self {
        Self::Suffix(length)
    }

    fn to_header(self) -> String {
        match self {
            Self::Suffix(length) => format!("bytes=-{length}"),
            Self::Offset { start, end: Some(end) } => format!("bytes={start}-{end}"),
            Self::Offset { start, end: None } => format!("bytes={start}-"),
        }
    }
}

pub async fn read_body(response: reqwest::Response, path: Option<&str>) -> Result<String, ConnectorError> {
    response.text().await.map_err(|e| {
        tracing::error!(path, error = %e, "failed to read the S3 response body");
        ConnectorError::IOError("failed to read the S3 response body".to_string())
    })
}

fn resolve_endpoint(endpoint: Option<&str>, region: &str) -> Result<Url, ConnectorError> {
    match endpoint.map(str::trim).filter(|value| !value.is_empty()) {
        // The regional host, not the global `s3.amazonaws.com`: path-style
        // requests to the global host are redirected for every region other
        // than us-east-1, and a redirect drops the signed headers.
        None => parse_url(&format!("https://s3.{region}.amazonaws.com")),
        Some(endpoint) => endpoint_url(endpoint),
    }
}

fn endpoint_url(endpoint: &str) -> Result<Url, ConnectorError> {
    if endpoint.contains("://") {
        parse_url(endpoint)
    } else {
        parse_url(&format!("https://{endpoint}"))
    }
}

/// The region named by an AWS S3 endpoint host, such as `us-east-2` in
/// `s3.us-east-2.amazonaws.com`, `s3-us-west-2.amazonaws.com` or
/// `s3.dualstack.eu-west-1.amazonaws.com`. `None` for the global host and
/// for anything that is not S3, such as a load balancer or a PrivateLink
/// service fronting an S3-compatible store, whose region says nothing about
/// the store's own.
pub(crate) fn region_from_endpoint(endpoint: &str) -> Option<String> {
    let url = endpoint_url(endpoint.trim()).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    let labels = host
        .strip_suffix(".amazonaws.com")
        .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
        .or_else(|| host.strip_suffix(".amazonaws.eu"))?;
    // S3 interface endpoints end in `.s3.<region>.vpce.amazonaws.com`.
    let labels = labels.strip_suffix(".vpce").unwrap_or(labels);
    let mut labels = labels.rsplit('.');
    let last = labels.next()?;
    if let Some(region) = last.strip_prefix("s3-fips-").or_else(|| last.strip_prefix("s3-")) {
        return is_aws_region(region).then(|| region.to_string());
    }
    let service = match labels.next()? {
        "dualstack" => labels.next()?,
        service => service,
    };
    (service.starts_with("s3") && is_aws_region(last)).then(|| last.to_string())
}

/// `us-east-2`, `us-gov-west-1`, `cn-north-1`, `eusc-de-east-1` and the like.
/// The shape check keeps labels such as `s3-external-1` from being taken for
/// a region.
pub(crate) fn is_aws_region(value: &str) -> bool {
    let mut parts = value.split('-');
    let Some(country) = parts.next() else { return false };
    let rest: Vec<&str> = parts.collect();
    let Some((number, words)) = rest.split_last() else {
        return false;
    };
    (country.len() == 2 || country == "eusc")
        && country.bytes().all(|b| b.is_ascii_lowercase())
        && !words.is_empty()
        && words
            .iter()
            .all(|w| !w.is_empty() && w.bytes().all(|b| b.is_ascii_lowercase()))
        && !number.is_empty()
        && number.bytes().all(|b| b.is_ascii_digit())
}

fn parse_url(raw: &str) -> Result<Url, ConnectorError> {
    Url::parse(raw).map_err(|e| ConnectorError::ConfigError(format!("invalid S3 URL '{raw}': {e}")))
}

fn non_empty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListBucketResult {
    #[serde(default)]
    is_truncated: bool,
    #[serde(default)]
    next_continuation_token: Option<String>,
    #[serde(default, rename = "Contents")]
    contents: Vec<ListEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListEntry {
    key: String,
    size: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Serves `responses` in order, one per request, and records the raw
    /// request lines so tests can assert on what was actually sent.
    struct Stub {
        addr: std::net::SocketAddr,
        requests: Arc<tokio::sync::Mutex<Vec<String>>>,
    }

    async fn spawn_stub(responses: Vec<(u16, &'static str)>) -> Stub {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let index = AtomicUsize::new(0);

        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let is_head = request.starts_with("HEAD ");
                recorded.lock().await.push(request);

                let i = index.fetch_add(1, Ordering::SeqCst).min(responses.len() - 1);
                let (status, body) = responses[i];
                // As S3 does, a HEAD reports the object's length but sends no
                // body, so content-length is computed before dropping it.
                let length = body.len();
                let body = if is_head { "" } else { body };
                let response = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/xml\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                sock.write_all(response.as_bytes()).await.unwrap();
            }
        });

        Stub { addr, requests }
    }

    fn client_with_read_timeout(addr: std::net::SocketAddr, read_timeout: Duration) -> S3Client {
        S3Client::new(S3ClientConfig {
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{addr}")),
            credentials: Credentials {
                access_key_id: "test-access-key".to_string(),
                secret_access_key: "test-secret-key".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout,
        })
        .unwrap()
    }

    fn client_for(addr: std::net::SocketAddr) -> S3Client {
        client_with_read_timeout(addr, Duration::from_secs(5))
    }

    async fn spawn_slow_stream_server() -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = sock.read(&mut chunk).await.unwrap();
                request.extend_from_slice(&chunk[..n]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            sock.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 25\r\nconnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_millis(75)).await;
                sock.write_all(b"chunk").await.unwrap();
            }
        });
        addr
    }

    const PAGE_ONE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok/1+2</NextContinuationToken>
<Contents><Key>data/a.csv</Key><Size>10</Size></Contents>
<Contents><Key>data/b.csv</Key><Size>20</Size></Contents>
</ListBucketResult>"#;

    const PAGE_TWO: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult><IsTruncated>false</IsTruncated>
<Contents><Key>data/c.csv</Key><Size>30</Size></Contents>
</ListBucketResult>"#;

    const EMPTY_PAGE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"#;

    #[tokio::test]
    async fn head_reads_the_content_length() {
        let stub = spawn_stub(vec![(200, "1234567")]).await;
        let meta = client_for(stub.addr).head("data/a.csv").await.unwrap();
        assert_eq!(meta, ObjectMeta { content_length: 7 });

        let requests = stub.requests.lock().await;
        assert!(
            requests[0].starts_with("HEAD /test-bucket/data/a.csv "),
            "unexpected request: {}",
            requests[0]
        );
        assert!(requests[0].contains("authorization: AWS4-HMAC-SHA256 Credential="));
    }

    #[tokio::test]
    async fn get_sends_a_range_header_when_asked() {
        let stub = spawn_stub(vec![(200, "payload")]).await;
        client_for(stub.addr)
            .get("data/a.csv", Some(ByteRange::new(5, Some(9))))
            .await
            .unwrap();

        let requests = stub.requests.lock().await;
        assert!(requests[0].contains("range: bytes=5-9"), "{}", requests[0]);
        // The signature must cover the range header, or S3 rejects it.
        assert!(requests[0].contains("SignedHeaders=host;range;"), "{}", requests[0]);
    }

    #[tokio::test]
    async fn streaming_allows_total_transfer_time_to_exceed_the_read_timeout() {
        let addr = spawn_slow_stream_server().await;
        let stream = client_with_read_timeout(addr, Duration::from_millis(150))
            .get_stream("data/a.csv")
            .await
            .unwrap();
        let body = stream.try_collect::<Vec<_>>().await.unwrap().concat();
        assert_eq!(body, b"chunkchunkchunkchunkchunk");
    }

    #[tokio::test]
    async fn get_without_a_range_sends_no_range_header() {
        let stub = spawn_stub(vec![(200, "payload")]).await;
        client_for(stub.addr).get("data/a.csv", None).await.unwrap();

        let requests = stub.requests.lock().await;
        assert!(!requests[0].to_lowercase().contains("range:"), "{}", requests[0]);
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let stub = spawn_stub(vec![(301, "")]).await;
        let error = client_for(stub.addr).get("data/a.csv", None).await.unwrap_err();
        assert_eq!(
            error.message(),
            "Failed to read 'data/a.csv': S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"
        );

        let requests = stub.requests.lock().await;
        assert_eq!(requests.len(), 1);
    }

    #[tokio::test]
    async fn get_streams_the_body() {
        let stub = spawn_stub(vec![(200, "payload")]).await;
        let response = client_for(stub.addr).get("data/a.csv", None).await.unwrap();
        assert_eq!(response.text().await.unwrap(), "payload");
    }

    #[tokio::test]
    async fn list_follows_continuation_tokens() {
        let stub = spawn_stub(vec![(200, PAGE_ONE), (200, PAGE_TWO)]).await;
        let entries = client_for(stub.addr).list("data/").await.unwrap();

        assert_eq!(
            entries,
            vec![
                ObjectEntry {
                    key: "data/a.csv".into(),
                    size: 10
                },
                ObjectEntry {
                    key: "data/b.csv".into(),
                    size: 20
                },
                ObjectEntry {
                    key: "data/c.csv".into(),
                    size: 30
                },
            ]
        );

        let requests = stub.requests.lock().await;
        assert_eq!(requests.len(), 2, "expected one request per page");
        assert!(requests[0].contains("list-type=2"), "{}", requests[0]);
        assert!(requests[0].contains("prefix=data%2F"), "{}", requests[0]);
        // The token is AWS-encoded, not form-encoded: `+` would otherwise be
        // sent raw and decode back as a space, breaking the signature.
        assert!(
            requests[1].contains("continuation-token=tok%2F1%2B2"),
            "{}",
            requests[1]
        );
    }

    #[tokio::test]
    async fn list_stops_when_truncated_without_a_token() {
        let truncated_without_token = r#"<ListBucketResult><IsTruncated>true</IsTruncated>
<Contents><Key>a.csv</Key><Size>1</Size></Contents></ListBucketResult>"#;
        let stub = spawn_stub(vec![(200, truncated_without_token)]).await;

        let entries = client_for(stub.addr).list("").await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(stub.requests.lock().await.len(), 1, "must not loop");
    }

    #[tokio::test]
    async fn list_handles_an_empty_bucket() {
        let stub = spawn_stub(vec![(200, EMPTY_PAGE)]).await;
        assert!(client_for(stub.addr).list("").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn list_omits_an_empty_prefix() {
        let stub = spawn_stub(vec![(200, EMPTY_PAGE)]).await;
        client_for(stub.addr).list("").await.unwrap();

        let requests = stub.requests.lock().await;
        assert!(!requests[0].contains("prefix="), "{}", requests[0]);
    }

    #[tokio::test]
    async fn malformed_listing_xml_is_an_io_error() {
        let stub = spawn_stub(vec![(200, "not xml at all")]).await;
        let error = client_for(stub.addr).list("").await.unwrap_err();
        assert!(matches!(error, ConnectorError::IOError(_)), "{error:?}");
    }

    #[tokio::test]
    async fn forbidden_list_is_reported_with_the_s3_code() {
        let body = r#"<Error><Code>InvalidAccessKeyId</Code><Message>m</Message></Error>"#;
        let stub = spawn_stub(vec![(403, body)]).await;

        let error = client_for(stub.addr).list("").await.unwrap_err();
        assert_eq!(error.message(), "the access key ID does not exist (InvalidAccessKeyId)");
    }

    #[tokio::test]
    async fn missing_object_is_not_found() {
        let stub = spawn_stub(vec![(404, "")]).await;
        let error = client_for(stub.addr).head("gone.csv").await.unwrap_err();
        assert!(matches!(error, ConnectorError::NotFound(_)), "{error:?}");
        assert_eq!(error.message(), "'gone.csv' not found");
    }

    async fn spawn_head_400(bucket_region: &'static str) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16384];
            let _ = sock.read(&mut buf).await.unwrap();
            let response = format!(
                "HTTP/1.1 400 Bad Request\r\nx-amz-bucket-region: {bucket_region}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
            sock.write_all(response.as_bytes()).await.unwrap();
        });
        addr
    }

    /// AWS's answer to a `HEAD` signed for the wrong region: a bare 400 whose
    /// only clue is the bucket region header.
    #[tokio::test]
    async fn head_signed_for_the_wrong_region_is_a_config_error() {
        let addr = spawn_head_400("us-east-2").await;
        let error = client_for(addr).head("a.bin").await.unwrap_err();
        assert!(matches!(error, ConnectorError::ConfigError(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "Cannot read 'a.bin': the request was signed for the wrong region (the bucket is in 'us-east-2'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    /// The client signs for us-east-1, so a bucket there rules the region out.
    #[tokio::test]
    async fn head_400_from_the_signed_region_stays_an_io_error() {
        let addr = spawn_head_400("us-east-1").await;
        let error = client_for(addr).head("a.bin").await.unwrap_err();
        assert!(matches!(error, ConnectorError::IOError(_)), "{error:?}");
        assert_eq!(error.message(), "Cannot read 'a.bin'");
    }

    /// A stub cannot have an AWS host name, so the endpoint region is set here.
    #[tokio::test]
    async fn head_400_through_another_regions_endpoint_is_a_config_error() {
        let addr = spawn_head_400("us-east-1").await;
        let mut client = client_for(addr);
        client.endpoint_region = Some("ap-east-1".to_string());
        let error = client.head("a.bin").await.unwrap_err();
        assert!(matches!(error, ConnectorError::ConfigError(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "Cannot read 'a.bin': the bucket is in a different region than the endpoint (the bucket is in 'us-east-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn endpoint_region_comes_from_an_aws_endpoint_only() {
        let client = |endpoint: Option<&str>| {
            S3Client::new(S3ClientConfig {
                bucket: "b".to_string(),
                region: "ap-east-1".to_string(),
                endpoint: endpoint.map(str::to_string),
                credentials: Credentials {
                    access_key_id: "k".to_string(),
                    secret_access_key: "s".to_string(),
                    session_token: None,
                },
                ca_cert: None,
                connect_timeout: Duration::from_secs(5),
                read_timeout: Duration::from_secs(5),
            })
            .unwrap()
        };
        assert_eq!(
            client(Some("https://s3.us-east-1.amazonaws.com"))
                .endpoint_region
                .as_deref(),
            Some("us-east-1")
        );
        assert_eq!(client(None).endpoint_region.as_deref(), Some("ap-east-1"));
        assert_eq!(client(Some("http://minio:9000")).endpoint_region, None);
    }

    #[tokio::test]
    async fn bodiless_get_400_with_another_bucket_region_stays_an_io_error() {
        let addr = spawn_head_400("us-east-2").await;
        let error = client_for(addr).get("a.bin", None).await.unwrap_err();
        assert!(matches!(error, ConnectorError::IOError(_)), "{error:?}");
        assert_eq!(error.message(), "Failed to read 'a.bin'");
    }

    /// The response promises more body than it sends, so reading it fails.
    #[tokio::test]
    async fn truncated_get_400_with_another_bucket_region_stays_an_io_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16384];
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 400 Bad Request\r\nx-amz-bucket-region: us-east-2\r\ncontent-length: 4096\r\nconnection: close\r\n\r\n<Error><Code>InvalidArg",
            )
            .await
            .unwrap();
        });
        let error = client_for(addr).get("a.bin", None).await.unwrap_err();
        assert!(matches!(error, ConnectorError::IOError(_)), "{error:?}");
        assert_eq!(error.message(), "Failed to read 'a.bin'");
    }

    #[tokio::test]
    async fn unreachable_endpoint_does_not_leak_the_uri() {
        let client = S3Client::new(S3ClientConfig {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            // Reserved for documentation; nothing listens here.
            endpoint: Some("http://192.0.2.1:9".to_string()),
            credentials: Credentials {
                access_key_id: "k".to_string(),
                secret_access_key: "s".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_millis(200),
            read_timeout: Duration::from_millis(200),
        })
        .unwrap();

        let error = client.head("a.csv").await.unwrap_err();
        assert!(matches!(error, ConnectorError::ConnectionError(_)), "{error:?}");
        assert!(!error.message().contains("192.0.2.1"), "{}", error.message());
    }

    #[test]
    fn endpoint_defaults_to_the_regional_aws_host() {
        let url = resolve_endpoint(None, "eu-west-1").unwrap();
        assert_eq!(url.as_str(), "https://s3.eu-west-1.amazonaws.com/");
    }

    #[test]
    fn endpoint_without_a_scheme_is_assumed_https() {
        let url = resolve_endpoint(Some("minio.example.com"), "us-east-1").unwrap();
        assert_eq!(url.as_str(), "https://minio.example.com/");
    }

    #[test]
    fn endpoint_scheme_is_preserved() {
        let url = resolve_endpoint(Some("http://minio:9000"), "us-east-1").unwrap();
        assert_eq!(url.as_str(), "http://minio:9000/");
    }

    #[test]
    fn aws_region_shape() {
        for region in [
            "us-east-1",
            "us-gov-west-1",
            "cn-north-1",
            "ap-southeast-7",
            "eusc-de-east-1",
        ] {
            assert!(is_aws_region(region), "{region}");
        }
        for value in [
            "external-1",
            "s3-external-1",
            "u-east-1",
            "europe-west-1",
            "fips-us-gov-west-1",
            "euro-de-east-1",
            "us-east",
            "us--1",
            "US-EAST-1",
            "",
        ] {
            assert!(!is_aws_region(value), "{value}");
        }
    }

    #[test]
    fn blank_endpoint_falls_back_to_the_default() {
        for blank in [Some(""), Some("   "), None] {
            let url = resolve_endpoint(blank, "us-east-1").unwrap();
            assert_eq!(url.as_str(), "https://s3.us-east-1.amazonaws.com/");
        }
    }

    #[tokio::test]
    async fn object_keys_are_aws_encoded_in_the_path() {
        let stub = spawn_stub(vec![(200, "")]).await;
        client_for(stub.addr).head("data/a file (1).csv").await.unwrap();

        let requests = stub.requests.lock().await;
        assert!(
            requests[0].starts_with("HEAD /test-bucket/data/a%20file%20%281%29.csv "),
            "unexpected request: {}",
            requests[0]
        );
    }
}
