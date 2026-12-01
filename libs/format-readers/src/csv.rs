use std::io::Cursor;
use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow_csv::ReaderBuilder as CsvReaderBuilder;
use bytes::Bytes;
use commons::api::connector::QueryOutput;
use commons::api::errors::ConnectorError;
#[cfg(feature = "opendal")]
use opendal::Reader;

use super::ByteStream;

/// Infer a CSV schema from the first `MAX_SCHEMA_SAMPLE` bytes a
/// reader yields. Sampling is what makes inference affordable over an object
/// that has not been fetched yet.
#[cfg(feature = "opendal")]
pub async fn read_csv_schema(reader: Reader) -> Result<Schema, ConnectorError> {
    let sample = super::read_sample(super::reader_stream(reader, "CSV").await?).await?;
    infer_csv_schema(&sample)
}

/// Infer a CSV schema from a response already held in memory.
///
/// Reads the whole buffer rather than a sample: the bytes are already here, so
/// sampling would save no I/O while making inference depend on where the first
/// megabyte happens to end -- a column that only turns non-numeric later would
/// be typed from its prefix and then fail to decode.
pub fn read_csv_schema_bytes(data: &[u8]) -> Result<Schema, ConnectorError> {
    infer_csv_schema(data)
}

fn infer_csv_schema(data: &[u8]) -> Result<Schema, ConnectorError> {
    let (schema, _) = arrow_csv::reader::Format::default()
        .with_header(true)
        .infer_schema(Cursor::new(data), None)
        .map_err(|e| ConnectorError::IOError(format!("Failed to infer CSV schema: {e}")))?;
    Ok(schema)
}

#[cfg(feature = "opendal")]
pub async fn read_csv_batches(reader: Reader, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    csv_batches(super::reader_stream(reader, "CSV").await?, schema, batch_size).await
}

/// Decode CSV record batches from a response already held in memory.
pub async fn read_csv_batches_bytes(data: Bytes, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    csv_batches(super::bytes_stream(data), schema, batch_size).await
}

async fn csv_batches(stream: ByteStream, schema: &Arc<Schema>, batch_size: usize) -> QueryOutput {
    let decoder = CsvReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(batch_size)
        .build_decoder();

    super::decode_stream(stream, super::Decoder::Csv(Box::new(decoder)), "CSV").await
}

/// The in-memory path has no `opendal` dependency to exercise, so it is
/// covered separately from the reader-based tests below.
#[cfg(test)]
mod bytes_tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use futures::TryStreamExt;

    #[tokio::test]
    async fn test_csv_bytes_roundtrip() {
        let csv_data = Bytes::from_static(b"id,name,score\n1,alice,95.5\n2,bob,87.0\n3,charlie,92.3\n");

        let schema = read_csv_schema_bytes(&csv_data).unwrap();
        assert_eq!(schema.fields().len(), 3);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));
        let batches: Vec<_> = read_csv_batches_bytes(csv_data, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
        let ids = batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.value(0), 1);
        let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(2), "charlie");
    }

    /// The final row of a buffer with no trailing newline must still be seen.
    #[test]
    fn test_csv_bytes_schema_no_trailing_newline() {
        let schema = read_csv_schema_bytes(b"id\n1\nnot_a_number").unwrap();
        assert_eq!(*schema.field_with_name("id").unwrap().data_type(), DataType::Utf8);
    }

    /// The in-memory path infers over the whole buffer, not a prefix of it.
    /// A column that stays numeric for the first megabyte and only turns
    /// non-numeric well beyond it must widen to Utf8; typed from a sample it
    /// would come back Int64 and then fail to decode that row.
    #[test]
    fn test_csv_bytes_schema_reads_past_the_sample_limit() {
        let mut data = String::from("id\n");
        while data.len() < super::super::MAX_SCHEMA_SAMPLE * 2 {
            data.push_str("1\n");
        }
        data.push_str("not_a_number\n");

        let schema = read_csv_schema_bytes(data.as_bytes()).unwrap();
        assert_eq!(
            *schema.field_with_name("id").unwrap().data_type(),
            DataType::Utf8,
            "inference stopped at the sample limit and missed the widening row"
        );
    }
}

#[cfg(all(test, feature = "opendal"))]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use futures::TryStreamExt;
    use opendal::{Operator, services::Fs, services::Memory};

    async fn memory_reader(data: &[u8]) -> Reader {
        let op = Operator::new(Memory::default()).unwrap();
        op.write("test.csv", data.to_vec()).await.unwrap();
        op.reader("test.csv").await.unwrap()
    }

    async fn chunked_reader(data: &[u8], chunk_size: usize) -> Reader {
        let op = Operator::new(Memory::default()).unwrap();
        op.write("test.csv", data.to_vec()).await.unwrap();
        op.reader_with("test.csv").chunk(chunk_size).await.unwrap()
    }

    #[tokio::test]
    async fn test_csv_roundtrip() {
        let csv_data = b"id,name,score\n1,alice,95.5\n2,bob,87.0\n3,charlie,92.3\n";

        let reader = memory_reader(csv_data).await;
        let schema = read_csv_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 3);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));

        let reader = memory_reader(csv_data).await;
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);

        let ids = batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 2);

        let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(0), "alice");

        let scores = batches[0].column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((scores.value(0) - 95.5).abs() < f64::EPSILON);
    }

    fn testdata_reader(filename: &str) -> Reader {
        let testdata_dir = format!("{}/testdata", env!("CARGO_MANIFEST_DIR"));
        let op = Operator::new(Fs::default().root(&testdata_dir)).unwrap();
        futures::executor::block_on(op.reader(filename)).unwrap()
    }

    #[tokio::test]
    async fn test_csv_schema_no_trailing_newline() {
        // The last row (no trailing newline) contains "not_a_number", which
        // forces `id` to be inferred as Utf8 instead of Int64.  If
        // read_sample dropped the last row, id would be inferred as Int64.
        let csv_data = b"id\n1\nnot_a_number";
        let reader = memory_reader(csv_data).await;
        let schema = read_csv_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(*schema.field_with_name("id").unwrap().data_type(), DataType::Utf8);
    }

    #[tokio::test]
    async fn test_csv_malformed_line_no_trailing_newline() {
        let csv_data = b"id\n1\nnot_an_int";
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let reader = memory_reader(csv_data).await;
        let result: Result<Vec<_>, _> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_csv_no_trailing_newline() {
        let csv_data = b"id,name,score\n1,alice,95.5\n2,bob,87.0\n3,charlie,92.3";

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));

        let reader = memory_reader(csv_data).await;
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        let last_batch = batches.last().unwrap();
        let names = last_batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(names.len() - 1), "charlie");
    }

    #[tokio::test]
    async fn test_csv_record_split_across_chunks() {
        // "id,name,score\n1,alice,95.5\n2,bob,87.0\n" is 40 bytes.
        // chunk_size=10 forces records to be split across multiple chunks.
        let csv_data = b"id,name,score\n1,alice,95.5\n2,bob,87.0\n";

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]));

        let reader = chunked_reader(csv_data, 10).await;
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        let last_batch = batches.last().unwrap();
        let names = last_batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(names.len() - 1), "bob");
    }

    #[tokio::test]
    async fn test_csv_single_row_no_trailing_newline() {
        let csv_data = b"id,name\n1,alice";

        let reader = memory_reader(csv_data).await;
        let schema = read_csv_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 2);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let reader = memory_reader(csv_data).await;
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);

        let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.value(0), "alice");
    }

    #[tokio::test]
    async fn test_csv_empty_input() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let reader = memory_reader(b"").await;
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
    }

    #[tokio::test]
    async fn test_csv_only_newlines() {
        let reader = memory_reader(b"\n\n").await;
        let schema = read_csv_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 0);
    }

    #[tokio::test]
    async fn test_csv_schema_from_file() {
        let reader = testdata_reader("sample.csv");
        let schema = read_csv_schema(reader).await.unwrap();
        assert_eq!(schema.fields().len(), 4);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(2).name(), "score");
        assert_eq!(schema.field(3).name(), "active");
    }

    #[tokio::test]
    async fn test_csv_batches_from_file() {
        let reader = testdata_reader("sample.csv");
        let schema = read_csv_schema(reader).await.unwrap();

        let schema = Arc::new(schema);
        let reader = testdata_reader("sample.csv");
        let batches: Vec<_> = read_csv_batches(reader, &schema, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5);
    }
}
