//! Exercises the connector against a real S3-compatible endpoint.
//!
//! The unit suite runs against stubs that do not verify signatures, so it
//! cannot tell a correct signature from a well-formed but invalid one. These
//! tests can: the server rejects anything it cannot verify, and
//! [`wrong_secret_is_rejected`] proves it is in fact checking.
//!
//! Ignored by default so a run without a backend reports them as ignored
//! rather than as passing. `make test-s3-live` brings SeaweedFS up and runs
//! them; the `DCH_S3_TEST_ENDPOINT` gate then turns a missing backend into a
//! clear skip instead of a connection error.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, BinaryArray};
use arrow::record_batch::RecordBatch;
use commons::api::connector::{BinaryQuery, DataReader, QueryOptions};
use commons::api::errors::ConnectorError;
use commons::utils::config::ConnectorConfig;
use futures::TryStreamExt;
use s3_connector::client::{ByteRange, S3Client, S3ClientConfig};
use s3_connector::connector::S3Reader;
use s3_connector::signing::Credentials;

struct Backend {
    endpoint: String,
    bucket: String,
    access_key_id: String,
    secret_access_key: String,
}

/// `None` when the backend is not configured, so the suite stays green
/// without one rather than failing for an absent dependency.
fn backend() -> Option<Backend> {
    let endpoint = std::env::var("DCH_S3_TEST_ENDPOINT").ok().filter(|v| !v.is_empty())?;
    Some(Backend {
        endpoint,
        bucket: std::env::var("DCH_S3_TEST_BUCKET").unwrap_or_else(|_| "dch-test".to_string()),
        access_key_id: std::env::var("DCH_S3_TEST_ACCESS_KEY").unwrap_or_else(|_| "dchtestkey".to_string()),
        secret_access_key: std::env::var("DCH_S3_TEST_SECRET_KEY").unwrap_or_else(|_| "dchtestsecret123".to_string()),
    })
}

fn client_with(backend: &Backend, secret: &str) -> S3Client {
    S3Client::new(S3ClientConfig {
        bucket: backend.bucket.clone(),
        region: "us-east-1".to_string(),
        endpoint: Some(backend.endpoint.clone()),
        credentials: Credentials {
            access_key_id: backend.access_key_id.clone(),
            secret_access_key: secret.to_string(),
            session_token: None,
        },
        ca_cert: None,
        connect_timeout: Duration::from_secs(10),
        read_timeout: Duration::from_secs(30),
    })
    .expect("client")
}

fn reader_for(backend: &Backend) -> S3Reader {
    S3Reader::new(
        Arc::new(client_with(backend, &backend.secret_access_key)),
        None,
        ConnectorConfig::default(),
    )
}

/// Runs `body` against the backend, or reports the skip and returns.
macro_rules! with_backend {
    ($body:expr) => {
        match backend() {
            Some(backend) => $body(backend).await,
            None => eprintln!("skipped: DCH_S3_TEST_ENDPOINT is not set"),
        }
    };
}

async fn collect_rows(stream: commons::api::connector::OutputStream) -> usize {
    let batches: Vec<RecordBatch> = stream.try_collect().await.expect("batches");
    batches.iter().map(|b| b.num_rows()).sum()
}

/// Signs a canonical query string, which no stub test can validate.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn check_connection_succeeds() {
    with_backend!(async |backend: Backend| {
        reader_for(&backend).check_connection().await.expect("check");
    });
}

/// Proves the server verifies signatures, which is what makes every other
/// test here meaningful rather than merely well-formed.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn wrong_secret_is_rejected() {
    with_backend!(async |backend: Backend| {
        let reader = S3Reader::new(
            Arc::new(client_with(&backend, "definitely-not-the-secret")),
            None,
            ConnectorConfig::default(),
        );
        let error = reader.check_connection().await.expect_err("must be refused");
        assert!(
            matches!(error, ConnectorError::ConnectionError(_)),
            "expected a connection error, got {error:?}"
        );
        assert!(
            error.message().contains("signature") || error.message().contains("access denied"),
            "unhelpful message: {}",
            error.message()
        );
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn list_tables_finds_the_fixtures() {
    with_backend!(async |backend: Backend| {
        let mut names: Vec<_> = reader_for(&backend)
            .list_tables(Some("data/%"), false)
            .await
            .expect("list")
            .into_iter()
            .map(|t| t.table_name)
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                "data/a file (1).csv",
                "data/sample.csv",
                "data/sample.json",
                "data/sample.jsonl",
                "data/sample.parquet",
            ]
        );
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn list_tables_narrows_by_prefix() {
    with_backend!(async |backend: Backend| {
        let names: Vec<_> = reader_for(&backend)
            .list_tables(Some("data/sample.c%"), false)
            .await
            .expect("list")
            .into_iter()
            .map(|t| t.table_name)
            .collect();
        assert_eq!(names, vec!["data/sample.csv"]);
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_csv() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = reader.schema("data/sample.csv").await.expect("schema");
        assert!(!query.schema.fields().is_empty());
        let rows = collect_rows(
            reader
                .read_tabular(query, &QueryOptions::default())
                .await
                .expect("read"),
        )
        .await;
        assert!(rows > 0, "expected rows");
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_jsonl() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = reader.schema("data/sample.jsonl").await.expect("schema");
        let rows = collect_rows(
            reader
                .read_tabular(query, &QueryOptions::default())
                .await
                .expect("read"),
        )
        .await;
        assert!(rows > 0, "expected rows");
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_json() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = reader.schema("data/sample.json").await.expect("schema");
        let rows = collect_rows(
            reader
                .read_tabular(query, &QueryOptions::default())
                .await
                .expect("read"),
        )
        .await;
        assert!(rows > 0, "expected rows");
    });
}

/// The ranged path: a suffix range for the footer, then column chunks. A
/// backend that does not honour `Range` fails here rather than silently
/// returning whole objects.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_parquet_over_ranges() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = reader.schema("data/sample.parquet").await.expect("schema");
        assert!(!query.schema.fields().is_empty());
        let rows = collect_rows(
            reader
                .read_tabular(query, &QueryOptions::default())
                .await
                .expect("read"),
        )
        .await;
        assert!(rows > 0, "expected rows");
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_binary() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = Arc::new(BinaryQuery::new("models/blob.bin".to_string()));
        reader.can_read_binary(query.clone()).await.expect("head");

        let stream = reader.read_binary(query).await.expect("read");
        let batches: Vec<RecordBatch> = stream.try_collect().await.expect("batches");
        let total: usize = batches
            .iter()
            .map(|b| {
                let col = b.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
                (0..col.len()).map(|i| col.value(i).len()).sum::<usize>()
            })
            .sum();
        assert_eq!(total, 5000, "the whole object should stream back");
    });
}

#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn missing_object_is_not_found() {
    with_backend!(async |backend: Backend| {
        let reader = reader_for(&backend);
        let query = Arc::new(BinaryQuery::new("models/absent.bin".to_string()));
        let error = reader.can_read_binary(query).await.expect_err("must fail");
        assert!(matches!(error, ConnectorError::NotFound(_)), "got {error:?}");
    });
}

/// Keys that need percent-encoding must be encoded identically in the
/// signature and in the request line. A mismatch between the two is a
/// signature error, and a wrong encoding in both is a 404 -- so a successful
/// read is the only outcome that proves it right.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn reads_a_key_needing_encoding() {
    with_backend!(async |backend: Backend| {
        let client = client_with(&backend, &backend.secret_access_key);
        let meta = client
            .head("data/a file (1).csv")
            .await
            .expect("encoded key must resolve");
        assert!(meta.content_length > 0);
    });
}

/// Ranges must actually be honoured, not merely accepted. Asserting on the
/// returned length catches a backend that ignores the header and sends the
/// whole object, which a Parquet read would absorb without complaint.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn ranged_reads_return_only_the_requested_bytes() {
    with_backend!(async |backend: Backend| {
        let client = client_with(&backend, &backend.secret_access_key);

        let head = client
            .get_range("models/blob.bin", ByteRange::new(0, Some(99)))
            .await
            .expect("range");
        assert_eq!(head.len(), 100, "server ignored the byte range");

        let middle = client
            .get_range("models/blob.bin", ByteRange::new(1000, Some(1099)))
            .await
            .expect("range");
        assert_eq!(middle.len(), 100);

        let suffix = client
            .get_range("models/blob.bin", ByteRange::suffix(64))
            .await
            .expect("suffix range");
        assert_eq!(suffix.len(), 64, "server does not support suffix ranges");

        let whole = client
            .get_range("models/blob.bin", ByteRange::new(0, None))
            .await
            .expect("open range");
        assert_eq!(whole.len(), 5000);
        assert_eq!(&whole[..100], &head[..], "ranges must be consistent with the object");
        assert_eq!(&whole[4936..], &suffix[..], "suffix range must come from the end");
    });
}

/// Listing more objects than fit in one page exercises continuation tokens
/// generated by the server, which carry characters the canonical query
/// string has to encode. No stub can produce a realistic one.
#[tokio::test]
#[ignore = "requires a local S3 backend; run with: make test-s3-live"]
async fn list_pages_through_a_server_continuation_token() {
    with_backend!(async |backend: Backend| {
        let client = client_with(&backend, &backend.secret_access_key);
        let entries = client.list("pages/").await.expect("list");
        assert_eq!(entries.len(), 1001, "pagination dropped or duplicated keys");

        let mut keys: Vec<_> = entries.iter().map(|e| e.key.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), 1001, "pagination returned duplicates");
    });
}
