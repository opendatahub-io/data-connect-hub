mod csv;
mod json;
mod jsonl;
#[cfg(feature = "opendal")]
mod opendal_error;
mod parquet;

use bytes::Bytes;
use commons::api::connector::QueryOutput;
use commons::api::errors::ConnectorError;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
#[cfg(feature = "opendal")]
use opendal::Reader;

pub use csv::{read_csv_batches_bytes, read_csv_schema_bytes};
pub use json::{read_json_batches, read_json_schema};
pub use jsonl::{read_jsonl_batches_bytes, read_jsonl_schema_bytes};
pub use parquet::{
    read_parquet_batches_bytes, read_parquet_batches_from, read_parquet_schema_bytes, read_parquet_schema_from,
};

#[cfg(feature = "opendal")]
pub use csv::{read_csv_batches, read_csv_schema};
#[cfg(feature = "opendal")]
pub use jsonl::{read_jsonl_batches, read_jsonl_schema};
#[cfg(feature = "opendal")]
pub use opendal_error::map_opendal_error;
#[cfg(feature = "opendal")]
pub use parquet::{read_parquet_batches, read_parquet_schema};

/// How much of a reader to pull before inferring a schema. Only the streaming
/// path samples: a response already in memory is inferred in full, since
/// sampling it would save no I/O.
#[cfg(any(feature = "opendal", test))]
const MAX_SCHEMA_SAMPLE: usize = 1_048_576;

/// The single input the format decoders consume.
///
/// Both sources of tabular data reduce to this: an object-storage reader
/// yielding chunks as they arrive, and a response already buffered in memory.
/// Keeping the decoders behind one type means the chunk-boundary handling
/// below is written once, and lets the in-memory path avoid `opendal` -- and
/// the statically linked cryptography it carries -- entirely.
pub(crate) type ByteStream = BoxStream<'static, Result<Bytes, ConnectorError>>;

/// Present an in-memory buffer as a single-chunk [`ByteStream`].
pub(crate) fn bytes_stream(data: Bytes) -> ByteStream {
    futures::stream::once(async move { Ok(data) }).boxed()
}

/// Present an `opendal` reader as a [`ByteStream`].
#[cfg(feature = "opendal")]
pub(crate) async fn reader_stream(reader: Reader, format: &str) -> Result<ByteStream, ConnectorError> {
    let owned = format.to_owned();
    let stream = reader
        .into_stream(..)
        .await
        .map_err(|e| map_opendal_error(&e, &format!("Failed to open {format} stream"), None))?;

    Ok(stream
        .map(move |result| match result {
            Ok(buffer) => Ok(buffer.to_bytes()),
            Err(e) => Err(map_opendal_error(&e, &format!("{owned} stream read error"), None)),
        })
        .boxed())
}

enum Decoder {
    Csv(Box<arrow_csv::reader::Decoder>),
    Json(Box<arrow_json::reader::Decoder>),
}

impl Decoder {
    fn decode(&mut self, buf: &[u8]) -> Result<usize, arrow::error::ArrowError> {
        match self {
            Decoder::Csv(d) => d.decode(buf),
            Decoder::Json(d) => d.decode(buf),
        }
    }

    fn flush(&mut self) -> Result<Option<arrow::record_batch::RecordBatch>, arrow::error::ArrowError> {
        match self {
            Decoder::Csv(d) => d.flush(),
            Decoder::Json(d) => d.flush(),
        }
    }
}

async fn decode_stream(mut byte_stream: ByteStream, mut decoder: Decoder, format: &str) -> QueryOutput {
    let format = format.to_owned();
    let stream = async_stream::try_stream! {
        while let Some(chunk) = byte_stream.try_next().await? {
            let mut offset = 0;
            while offset < chunk.len() {
                let consumed = decoder
                    .decode(&chunk[offset..])
                    .map_err(|e| ConnectorError::IOError(format!("{format} decode error: {e}")))?;

                if consumed == 0 {
                    if let Some(batch) = decoder
                        .flush()
                        .map_err(|e| ConnectorError::IOError(format!("{format} flush error: {e}")))? {
                        yield batch;
                    } else {
                        break;
                    }
                } else {
                    offset += consumed;
                }
            }
        }

        // Signal EOF so the decoder can finalize any partial record
        // (e.g. a CSV row without a trailing newline).
        decoder
            .decode(&[])
            .map_err(|e| ConnectorError::IOError(format!("{format} decode error: {e}")))?;

        if let Some(batch) = decoder
            .flush()
            .map_err(|e| ConnectorError::IOError(format!("{format} flush error: {e}")))? {
            yield batch;
        }
    };

    Ok(Box::pin(stream))
}

#[cfg(feature = "opendal")]
async fn read_sample(mut byte_stream: ByteStream) -> Result<Vec<u8>, ConnectorError> {
    let mut buf = Vec::new();
    let mut hit_limit = false;
    while let Some(chunk) = byte_stream.try_next().await? {
        // Bounded before the copy, not after: an in-memory source yields the
        // whole response as a single chunk, so appending first would copy and
        // then infer a schema over all of it rather than over the sample.
        let remaining = MAX_SCHEMA_SAMPLE - buf.len();
        if chunk.len() >= remaining {
            buf.extend_from_slice(&chunk[..remaining]);
            hit_limit = true;
            break;
        }
        buf.extend_from_slice(&chunk);
    }

    // Only truncate to the last complete line when we stopped due to the
    // sample-size limit — the trailing bytes may be a partial row.  When
    // the stream was fully consumed (natural EOF) every byte is valid.
    if hit_limit && let Some(pos) = buf.iter().rposition(|&b| b == b'\n') {
        buf.truncate(pos + 1);
    }

    Ok(buf)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FileFormat {
    Parquet,
    Csv,
    JsonLines,
    Json,
}

impl FileFormat {
    pub fn detect(path: &str, properties: Option<&str>) -> Result<Self, ConnectorError> {
        if let Some(fmt) = properties {
            return Self::from_format_str(fmt);
        }

        let path_only = path.split('?').next().unwrap_or(path);
        let lower = path_only.to_lowercase();
        if lower.ends_with(".parquet") {
            Ok(FileFormat::Parquet)
        } else if lower.ends_with(".csv") {
            Ok(FileFormat::Csv)
        } else if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") || lower.ends_with(".jsonlines") {
            Ok(FileFormat::JsonLines)
        } else if lower.ends_with(".json") {
            Ok(FileFormat::Json)
        } else {
            Err(ConnectorError::InvalidRequest(format!(
                "Cannot detect format for path: {path}. Set 'format' in connection properties."
            )))
        }
    }

    pub fn from_format_str(fmt: &str) -> Result<Self, ConnectorError> {
        match fmt.to_lowercase().as_str() {
            "parquet" => Ok(FileFormat::Parquet),
            "csv" => Ok(FileFormat::Csv),
            "jsonl" | "ndjson" | "jsonlines" => Ok(FileFormat::JsonLines),
            "json" => Ok(FileFormat::Json),
            other => Err(ConnectorError::InvalidRequest(format!("Unsupported format: {other}"))),
        }
    }

    pub fn from_content_type(content_type: &str) -> Result<Self, ConnectorError> {
        let media_type = content_type
            .parse::<mime::Mime>()
            .map_err(|e| ConnectorError::InvalidRequest(format!("Invalid Content-Type '{content_type}': {e}")))?;

        // Structured +json suffix applies regardless of top-level type
        // (e.g. application/problem+json, text/example+json).
        if media_type.suffix() == Some(mime::JSON) {
            return Ok(FileFormat::Json);
        }

        if media_type.type_() == mime::TEXT && media_type.subtype() == "csv" {
            return Ok(FileFormat::Csv);
        }

        if media_type.type_() == mime::APPLICATION {
            let sub = media_type.subtype().as_str();
            if sub == "json" {
                return Ok(FileFormat::Json);
            }
            if sub == "x-ndjson" || sub == "ndjson" || sub == "jsonl" || sub == "jsonlines" || sub == "x-jsonlines" {
                return Ok(FileFormat::JsonLines);
            }
            if sub == "vnd.apache.parquet" || sub == "x-parquet" {
                return Ok(FileFormat::Parquet);
            }
        }

        Err(ConnectorError::InvalidRequest(format!(
            "Cannot determine format from Content-Type '{content_type}'"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detect_format_from_properties() {
        assert_eq!(
            FileFormat::detect("anything", Some("parquet")).unwrap(),
            FileFormat::Parquet
        );
        assert_eq!(FileFormat::detect("anything", Some("csv")).unwrap(), FileFormat::Csv);
        assert_eq!(
            FileFormat::detect("anything", Some("jsonl")).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::detect("anything", Some("ndjson")).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::detect("anything", Some("jsonlines")).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(FileFormat::detect("anything", Some("json")).unwrap(), FileFormat::Json);
        assert_eq!(
            FileFormat::detect("anything", Some("Parquet")).unwrap(),
            FileFormat::Parquet
        );
    }

    #[test]
    fn test_detect_format_from_extension() {
        assert_eq!(
            FileFormat::detect("data/train.parquet", None).unwrap(),
            FileFormat::Parquet
        );
        assert_eq!(FileFormat::detect("data/train.csv", None).unwrap(), FileFormat::Csv);
        assert_eq!(
            FileFormat::detect("data/train.jsonl", None).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::detect("data/train.ndjson", None).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::detect("data/train.jsonlines", None).unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(FileFormat::detect("data/train.json", None).unwrap(), FileFormat::Json);
        assert_eq!(
            FileFormat::detect("data/train.PARQUET", None).unwrap(),
            FileFormat::Parquet
        );
    }

    #[test]
    fn test_detect_format_with_query_params() {
        assert_eq!(
            FileFormat::detect("data/file.csv?download=1", None).unwrap(),
            FileFormat::Csv
        );
        assert_eq!(
            FileFormat::detect("/api/export.parquet?token=abc", None).unwrap(),
            FileFormat::Parquet
        );
        assert_eq!(
            FileFormat::detect("data.jsonl?v=2&fmt=raw", None).unwrap(),
            FileFormat::JsonLines
        );
    }

    #[test]
    fn test_detect_format_unknown() {
        let result = FileFormat::detect("data/train.txt", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_detect_format_unsupported_property() {
        let result = FileFormat::detect("anything", Some("xml"));
        assert!(result.is_err());
    }

    #[test]
    fn test_from_content_type_json() {
        assert_eq!(
            FileFormat::from_content_type("application/json").unwrap(),
            FileFormat::Json
        );
        assert_eq!(
            FileFormat::from_content_type("application/json; charset=utf-8").unwrap(),
            FileFormat::Json
        );
        assert_eq!(
            FileFormat::from_content_type("application/problem+json").unwrap(),
            FileFormat::Json
        );
        assert_eq!(
            FileFormat::from_content_type("text/example+json").unwrap(),
            FileFormat::Json
        );
    }

    #[test]
    fn test_from_content_type_csv() {
        assert_eq!(FileFormat::from_content_type("text/csv").unwrap(), FileFormat::Csv);
        assert_eq!(
            FileFormat::from_content_type("text/csv; charset=utf-8").unwrap(),
            FileFormat::Csv
        );
    }

    #[test]
    fn test_from_content_type_jsonl() {
        assert_eq!(
            FileFormat::from_content_type("application/x-ndjson").unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::from_content_type("application/ndjson").unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::from_content_type("application/jsonl").unwrap(),
            FileFormat::JsonLines
        );
        assert_eq!(
            FileFormat::from_content_type("application/jsonlines").unwrap(),
            FileFormat::JsonLines
        );
    }

    #[test]
    fn test_from_content_type_parquet() {
        assert_eq!(
            FileFormat::from_content_type("application/vnd.apache.parquet").unwrap(),
            FileFormat::Parquet
        );
        assert_eq!(
            FileFormat::from_content_type("application/x-parquet").unwrap(),
            FileFormat::Parquet
        );
    }

    #[test]
    fn test_from_content_type_unknown() {
        assert!(FileFormat::from_content_type("text/plain").is_err());
        assert!(FileFormat::from_content_type("application/octet-stream").is_err());
    }
}
