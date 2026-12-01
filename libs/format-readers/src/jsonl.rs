use std::io::Cursor;
use std::sync::Arc;

use arrow::datatypes::Schema;
use bytes::Bytes;
use commons::api::connector::QueryOutput;
use commons::api::errors::ConnectorError;
#[cfg(feature = "opendal")]
use opendal::Reader;

use super::ByteStream;

/// Infer a JSON Lines schema from the first `MAX_SCHEMA_SAMPLE` bytes
/// a reader yields. Sampling is what makes inference affordable over an object
/// that has not been fetched yet.
#[cfg(feature = "opendal")]
pub async fn read_jsonl_schema(reader: Reader) -> Result<Schema, ConnectorError> {
    let sample = super::read_sample(super::reader_stream(reader, "JSONL").await?).await?;
    infer_jsonl_schema(&sample)
}

/// Infer a JSON Lines schema from a response already held in memory.
///
/// Reads the whole buffer rather than a sample: the bytes are already here, so
/// sampling would save no I/O while making inference depend on where the first
/// megabyte happens to end -- a single record larger than the sample would be
/// cut mid-object, and a column that only turns non-numeric later would be
/// typed from its prefix and then fail to decode.
pub fn read_jsonl_schema_bytes(data: &[u8]) -> Result<Schema, ConnectorError> {
    infer_jsonl_schema(data)
}

fn infer_jsonl_schema(data: &[u8]) -> Result<Schema, ConnectorError> {
    if data.iter().all(|&b| b.is_ascii_whitespace()) {
        return Err(ConnectorError::NoDataError);
    }
    let cursor = std::io::BufReader::new(Cursor::new(data));
    let (schema, _) = arrow_json::reader::infer_json_schema(cursor, None)
        .map_err(|e| ConnectorError::IOError(format!("Failed to infer JSONL schema: {e}")))?;
    Ok(schema)
}

#[cfg(feature = "opendal")]
pub async fn read_jsonl_batches(reader: Reader, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    jsonl_batches(super::reader_stream(reader, "JSONL").await?, schema, batch_size).await
}

/// Decode JSON Lines record batches from a response already held in memory.
pub async fn read_jsonl_batches_bytes(data: Bytes, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    jsonl_batches(super::bytes_stream(data), schema, batch_size).await
}

async fn jsonl_batches(stream: ByteStream, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    let decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .with_batch_size(batch_size)
        .with_coerce_primitive(true)
        .build_decoder()
        .map_err(|e| ConnectorError::IOError(format!("Failed to build JSONL decoder: {e}")))?;

    super::decode_stream(stream, super::Decoder::Json(Box::new(decoder)), "JSONL").await
}

/// The in-memory path has no `opendal` dependency to exercise, so it is
/// covered separately from the reader-based tests below.
#[cfg(test)]
mod bytes_tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field};
    use futures::TryStreamExt;

    #[tokio::test]
    async fn test_jsonl_bytes_roundtrip() {
        let data = Bytes::from_static(b"{\"id\":1,\"name\":\"alice\"}\n{\"id\":2,\"name\":\"bob\"}\n");

        let schema = read_jsonl_schema_bytes(&data).unwrap();
        assert_eq!(schema.fields().len(), 2);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batches: Vec<_> = read_jsonl_batches_bytes(data, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
        let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(1), "bob");
    }

    #[test]
    fn test_jsonl_bytes_blank_input_is_no_data() {
        let error = read_jsonl_schema_bytes(b"  \n").unwrap_err();
        assert!(matches!(error, ConnectorError::NoDataError), "error: {error}");
    }

    /// A single record larger than the sample limit must still be inferred.
    /// Sampled, the buffer would be cut mid-object with no newline to fall
    /// back to, and inference would fail on the fragment.
    #[test]
    fn test_jsonl_bytes_schema_handles_record_larger_than_sample() {
        let padding = "x".repeat(super::super::MAX_SCHEMA_SAMPLE * 2);
        let data = format!("{{\"id\":1,\"blob\":\"{padding}\"}}\n");

        let schema = read_jsonl_schema_bytes(data.as_bytes()).unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(*schema.field_with_name("blob").unwrap().data_type(), DataType::Utf8);
    }
}

#[cfg(all(test, feature = "opendal"))]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use futures::TryStreamExt;
    use opendal::{Operator, services::Fs, services::Memory};

    async fn memory_reader(data: &[u8]) -> Reader {
        let op = Operator::new(Memory::default()).unwrap();
        op.write("test.jsonl", data.to_vec()).await.unwrap();
        op.reader("test.jsonl").await.unwrap()
    }

    async fn chunked_reader(data: &[u8], chunk_size: usize) -> Reader {
        let op = Operator::new(Memory::default()).unwrap();
        op.write("test.jsonl", data.to_vec()).await.unwrap();
        op.reader_with("test.jsonl").chunk(chunk_size).await.unwrap()
    }

    #[tokio::test]
    async fn test_jsonl_roundtrip() {
        let jsonl_data =
            b"{\"id\":1,\"name\":\"alice\",\"score\":95.5}\n{\"id\":2,\"name\":\"bob\",\"score\":87.0}\n{\"id\":3,\"name\":\"charlie\",\"score\":92.3}\n";

        let reader = memory_reader(jsonl_data).await;
        let schema = read_jsonl_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 3);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));

        let reader = memory_reader(jsonl_data).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);

        let names = batches[0]
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");
        assert_eq!(names.value(2), "charlie");

        let scores = batches[0]
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((scores.value(0) - 95.5).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn test_jsonl_record_split_across_chunks() {
        // Each JSON object is ~20 bytes. chunk_size=10 forces records to
        // be split across multiple chunks.
        let jsonl_data = b"{\"id\":1,\"name\":\"alice\"}\n{\"id\":2,\"name\":\"bob\"}\n";

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));

        let reader = chunked_reader(jsonl_data, 10).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        let last_batch = batches.last().unwrap();
        let names = last_batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(names.len() - 1), "bob");
    }

    #[tokio::test]
    async fn test_jsonl_batch_size() {
        let lines: String = (0..100).map(|i| format!("{{\"id\":{i}}}\n")).collect();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));

        let reader = memory_reader(lines.as_bytes()).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 30)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 100);
        assert!(batches.len() >= 3);
    }

    #[tokio::test]
    async fn test_jsonl_malformed_line() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let reader = memory_reader(b"{\"id\":1}\nnot valid json\n{\"id\":3}\n").await;
        let result: Result<Vec<_>, _> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jsonl_malformed_line_no_trailing_newline() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let reader = memory_reader(b"{\"id\":1}\nnot valid json").await;
        let result: Result<Vec<_>, _> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jsonl_empty_input() {
        let reader = memory_reader(b"").await;
        let result = read_jsonl_schema(reader).await;
        assert!(matches!(result, Err(ConnectorError::NoDataError)));
    }

    #[tokio::test]
    async fn test_jsonl_type_conflict() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let reader = memory_reader(b"{\"id\":1}\n{\"id\":\"not_a_number\"}\n").await;
        let result: Result<Vec<_>, _> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jsonl_mixed_type_coerced_to_string() {
        let jsonl = b"{\"value\":42}\n{\"value\":\"text\"}\n";
        let reader = memory_reader(jsonl).await;
        let schema = read_jsonl_schema(reader).await.unwrap();
        assert_eq!(*schema.field_with_name("value").unwrap().data_type(), DataType::Utf8);

        let schema = Arc::new(schema);
        let reader = memory_reader(jsonl).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 2);

        let arr = batches[0]
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(arr.value(0), "42");
        assert_eq!(arr.value(1), "text");
    }

    #[tokio::test]
    async fn test_jsonl_schema_no_trailing_newline() {
        // The last row (no trailing newline) contains a string value for
        // "value", which forces the inferred type to Utf8 instead of Int64.
        // If read_sample dropped the last row, value would be inferred as Int64.
        let jsonl_data = b"{\"value\":1}\n{\"value\":\"text\"}";
        let reader = memory_reader(jsonl_data).await;
        let schema = read_jsonl_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(*schema.field_with_name("value").unwrap().data_type(), DataType::Utf8);
    }

    #[tokio::test]
    async fn test_jsonl_no_trailing_newline() {
        let jsonl_data = b"{\"id\":1,\"name\":\"alice\"}\n{\"id\":2,\"name\":\"bob\"}";

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));

        let reader = memory_reader(jsonl_data).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        let last_batch = batches.last().unwrap();
        let names = last_batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(names.len() - 1), "bob");
    }

    #[tokio::test]
    async fn test_jsonl_single_row_no_trailing_newline() {
        let jsonl_data = b"{\"id\":1,\"name\":\"alice\"}";

        let reader = memory_reader(jsonl_data).await;
        let schema = read_jsonl_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 2);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let reader = memory_reader(jsonl_data).await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);

        let names = batches[0]
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alice");
    }

    #[tokio::test]
    async fn test_jsonl_empty_input_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let reader = memory_reader(b"").await;
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
    }

    #[tokio::test]
    async fn test_jsonl_only_newlines() {
        let reader = memory_reader(b"\n\n").await;
        let result = read_jsonl_schema(reader).await;
        assert!(result.is_err());
    }

    fn testdata_reader(filename: &str) -> Reader {
        let testdata_dir = format!("{}/testdata", env!("CARGO_MANIFEST_DIR"));
        let op = Operator::new(Fs::default().root(&testdata_dir)).unwrap();
        futures::executor::block_on(op.reader(filename)).unwrap()
    }

    #[tokio::test]
    async fn test_jsonl_schema_from_file() {
        let reader = testdata_reader("sample.jsonl");
        let schema = read_jsonl_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 4);
    }

    #[tokio::test]
    async fn test_jsonl_batches_from_file() {
        let reader = testdata_reader("sample.jsonl");
        let schema = read_jsonl_schema(reader).await.unwrap();

        let schema = Arc::new(schema);
        let reader = testdata_reader("sample.jsonl");
        let batches: Vec<_> = read_jsonl_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5);
    }
}
