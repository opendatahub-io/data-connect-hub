//! Random access over an S3 object, backed by ranged `GET` requests.
//!
//! Parquet is read footer-first and then one column chunk at a time, so it
//! needs to seek rather than consume a byte stream. Serving those seeks as
//! HTTP range requests keeps reads proportional to the columns actually
//! projected, instead of downloading the whole object to read part of it.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, MetadataSuffixFetch};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

use crate::client::{ByteRange, S3Client};

/// How many range requests to keep in flight when Parquet asks for several at
/// once. Reading a row group fetches one range per projected column, and
/// issuing them together hides most of the per-request latency; the cap keeps
/// a wide projection from opening a connection per column.
const MAX_CONCURRENT_RANGES: usize = 8;

pub struct S3AsyncFileReader {
    client: Arc<S3Client>,
    key: String,
}

impl S3AsyncFileReader {
    pub fn new(client: Arc<S3Client>, key: String) -> Self {
        Self { client, key }
    }

    /// Carries the [`ConnectorError`](commons::api::errors::ConnectorError)
    /// through Parquet's error type so the actionable S3 message survives;
    /// `format_readers` unwraps it again.
    async fn fetch(&self, range: ByteRange) -> parquet::errors::Result<Bytes> {
        self.client
            .get_range(&self.key, range)
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))
    }
}

/// Parquet asks for a half-open `start..end`; HTTP ranges are inclusive.
fn to_byte_range(range: &Range<u64>) -> ByteRange {
    ByteRange::new(range.start, Some(range.end - 1))
}

impl AsyncFileReader for S3AsyncFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            // An empty range is not expressible as an HTTP range header, and
            // S3 would answer 416 rather than an empty body.
            if range.start >= range.end {
                return Ok(Bytes::new());
            }
            self.fetch(to_byte_range(&range)).await
        }
        .boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        // A shared reborrow, which is `Copy`, so every range's future can
        // hold one; `&mut self` could only be moved into the first.
        let this: &Self = self;
        async move {
            futures::stream::iter(ranges.into_iter().map(move |range| async move {
                if range.start >= range.end {
                    return Ok(Bytes::new());
                }
                this.fetch(to_byte_range(&range)).await
            }))
            .buffered(MAX_CONCURRENT_RANGES)
            .try_collect()
            .await
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_via_suffix_and_finish(self)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Lets Parquet read the footer with `bytes=-n` before the object length is
/// known, which avoids a `HEAD` on every open.
impl MetadataSuffixFetch for &mut S3AsyncFileReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move { self.fetch(ByteRange::suffix(suffix as u64)).await }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{S3Client, S3ClientConfig};
    use crate::signing::Credentials;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use commons::api::errors::ConnectorError;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn sample_parquet(rows: usize) -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..rows as i32).collect();
        let names: Vec<String> = (0..rows).map(|i| format!("name-{i}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(ids)), Arc::new(StringArray::from(names))],
        )
        .unwrap();

        let mut buffer = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    struct RangeServer {
        addr: std::net::SocketAddr,
        ranges: Arc<Mutex<Vec<String>>>,
    }

    /// Serves `object` over HTTP, honouring `Range` in both the `start-end`
    /// and suffix forms, and recording every range header it is asked for.
    async fn spawn_range_server(object: Bytes) -> RangeServer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let recorded = ranges.clone();

        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let object = object.clone();
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap();
                    let request = String::from_utf8_lossy(&buf[..n]).into_owned();

                    let header = request
                        .lines()
                        .find_map(|line| line.strip_prefix("range: ").or_else(|| line.strip_prefix("Range: ")))
                        .map(str::trim)
                        .map(str::to_string);
                    if let Some(header) = &header {
                        recorded.lock().unwrap().push(header.clone());
                    }

                    let total = object.len() as u64;
                    let (status, body) = match header.as_deref().and_then(|h| h.strip_prefix("bytes=")) {
                        Some(spec) if spec.starts_with('-') => {
                            let n: u64 = spec[1..].parse().unwrap();
                            let start = total.saturating_sub(n);
                            ("206 Partial Content", object.slice(start as usize..))
                        },
                        Some(spec) => {
                            let (start, end) = spec.split_once('-').unwrap();
                            let start: u64 = start.parse().unwrap();
                            let end: u64 = if end.is_empty() {
                                total - 1
                            } else {
                                end.parse::<u64>().unwrap().min(total - 1)
                            };
                            ("206 Partial Content", object.slice(start as usize..=end as usize))
                        },
                        None => ("200 OK", object.clone()),
                    };

                    let head = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    sock.write_all(head.as_bytes()).await.unwrap();
                    sock.write_all(&body).await.unwrap();
                });
            }
        });

        RangeServer { addr, ranges }
    }

    fn reader_for(addr: std::net::SocketAddr, key: &str) -> S3AsyncFileReader {
        let client = S3Client::new(S3ClientConfig {
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{addr}")),
            credentials: Credentials {
                access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
        })
        .unwrap();
        S3AsyncFileReader::new(Arc::new(client), key.to_string())
    }

    #[tokio::test]
    async fn reads_a_parquet_schema_over_ranges() {
        let server = spawn_range_server(sample_parquet(100)).await;
        let schema = format_readers::read_parquet_schema_from(reader_for(server.addr, "data/a.parquet"))
            .await
            .unwrap();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");
    }

    #[tokio::test]
    async fn reads_parquet_batches_over_ranges() {
        let server = spawn_range_server(sample_parquet(100)).await;
        let stream = format_readers::read_parquet_batches_from(reader_for(server.addr, "data/a.parquet"), 25)
            .await
            .unwrap();

        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
        assert!(batches.len() > 1, "a batch size below the row count should split");
    }

    /// The point of the exercise: reading the file must not pull it whole.
    #[tokio::test]
    async fn never_requests_the_whole_object() {
        let object = sample_parquet(2_000);
        let total = object.len() as u64;
        let server = spawn_range_server(object).await;

        let stream = format_readers::read_parquet_batches_from(reader_for(server.addr, "data/a.parquet"), 1_000)
            .await
            .unwrap();
        let _: Vec<RecordBatch> = stream.try_collect().await.unwrap();

        let ranges = server.ranges.lock().unwrap().clone();
        assert!(!ranges.is_empty(), "every read should have been a range request");

        let requested: u64 = ranges
            .iter()
            .map(|header| {
                let spec = header.strip_prefix("bytes=").unwrap();
                match spec.strip_prefix('-') {
                    Some(suffix) => suffix.parse().unwrap(),
                    None => {
                        let (start, end) = spec.split_once('-').unwrap();
                        end.parse::<u64>().unwrap() - start.parse::<u64>().unwrap() + 1
                    },
                }
            })
            .sum();
        assert!(
            requested < total,
            "requested {requested} bytes of a {total} byte object; reads should be partial"
        );
    }

    #[tokio::test]
    async fn footer_is_read_as_a_suffix_range() {
        let server = spawn_range_server(sample_parquet(10)).await;
        format_readers::read_parquet_schema_from(reader_for(server.addr, "data/a.parquet"))
            .await
            .unwrap();

        let ranges = server.ranges.lock().unwrap().clone();
        assert!(
            ranges.first().is_some_and(|r| r.starts_with("bytes=-")),
            "the first read should be a suffix fetch of the footer, got {ranges:?}"
        );
    }

    #[tokio::test]
    async fn empty_range_is_served_without_a_request() {
        let server = spawn_range_server(sample_parquet(10)).await;
        let mut reader = reader_for(server.addr, "data/a.parquet");

        assert!(reader.get_bytes(10..10).await.unwrap().is_empty());
        assert!(
            server.ranges.lock().unwrap().is_empty(),
            "an empty range should not reach the network"
        );
    }

    #[tokio::test]
    async fn concurrent_ranges_return_in_request_order() {
        let object = sample_parquet(50);
        let server = spawn_range_server(object.clone()).await;
        let mut reader = reader_for(server.addr, "data/a.parquet");

        let got = reader.get_byte_ranges(vec![0..4, 8..12, 4..8]).await.unwrap();

        assert_eq!(got[0], object.slice(0..4));
        assert_eq!(got[1], object.slice(8..12));
        assert_eq!(got[2], object.slice(4..8));
    }

    /// A refusal must keep its S3 message rather than surfacing as a generic
    /// Parquet IO error.
    #[tokio::test]
    async fn access_denied_survives_the_parquet_layer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await.unwrap();
                let body = r#"<Error><Code>AccessDenied</Code><Message>m</Message></Error>"#;
                let response = format!(
                    "HTTP/1.1 403 Forbidden\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let error = format_readers::read_parquet_schema_from(reader_for(addr, "datasets/a.parquet"))
            .await
            .unwrap_err();

        assert!(matches!(error, ConnectorError::ConnectionError(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "access denied for 'datasets/a.parquet', the credentials lack permission (AccessDenied)"
        );
    }
}
