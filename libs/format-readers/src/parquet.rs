use std::ops::Range;
use std::sync::Arc;

use arrow::datatypes::Schema;
use bytes::Bytes;
use commons::api::connector::QueryOutput;
use commons::api::errors::ConnectorError;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use parquet::arrow::async_reader::{AsyncFileReader, MetadataSuffixFetch, ParquetRecordBatchStreamBuilder};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;

/// Random access over a Parquet file already held in memory.
///
/// Parquet is read by seeking to the footer and then to individual column
/// chunks, so unlike CSV and JSON Lines it cannot be fed from a byte stream.
/// This supplies the same `AsyncFileReader` interface as the `opendal` reader
/// below, over a buffer, so the in-memory path needs no object-storage stack.
struct BytesAsyncReader {
    data: Bytes,
}

impl BytesAsyncReader {
    fn new(data: Bytes) -> Self {
        Self { data }
    }

    /// Clamped to the buffer: a truncated or corrupt file yields a short read
    /// that Parquet reports, rather than a panic from slicing out of bounds.
    fn slice(&self, range: Range<u64>) -> Bytes {
        let len = self.data.len() as u64;
        let start = range.start.min(len) as usize;
        // Not `range.end.clamp(range.start, len)`: `clamp` panics when its
        // lower bound exceeds its upper one, which is exactly the corrupt
        // footer case -- an offset past the end of the data -- that this is
        // here to turn into a short read.
        let end = (range.end.min(len) as usize).max(start);
        self.data.slice(start..end)
    }
}

impl AsyncFileReader for BytesAsyncReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let bytes = self.slice(range);
        async move { Ok(bytes) }.boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a parquet::arrow::arrow_reader::ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let metadata_reader =
                parquet::file::metadata::ParquetMetaDataReader::new().with_arrow_reader_options(options);
            let parquet_metadata = metadata_reader.load_via_suffix_and_finish(self).await?;
            Ok(Arc::new(parquet_metadata))
        }
        .boxed()
    }
}

impl MetadataSuffixFetch for &mut BytesAsyncReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let len = self.data.len() as u64;
        let bytes = self.slice(len.saturating_sub(suffix as u64)..len);
        async move { Ok(bytes) }.boxed()
    }
}

fn map_parquet_error(e: ParquetError, context: &str) -> ConnectorError {
    // Parquet reads through an `AsyncFileReader`, so a storage failure reaches
    // here wrapped as `External`. Unwrapping it keeps the actionable S3
    // message instead of reporting every refusal as a generic IO error.
    if let ParquetError::External(inner) = &e
        && let Some(connector_err) = inner.downcast_ref::<ConnectorError>()
    {
        return connector_err.clone();
    }
    ConnectorError::IOError(format!("{context}: {e}"))
}

/// Read a Parquet schema from a response already held in memory.
pub async fn read_parquet_schema_bytes(data: Bytes) -> Result<Schema, ConnectorError> {
    parquet_schema(BytesAsyncReader::new(data)).await
}

/// Read a Parquet schema through any random-access reader.
///
/// Connectors that fetch byte ranges themselves — object storage over plain
/// HTTP, for instance — supply their own [`AsyncFileReader`] here rather than
/// buffering the whole object to use [`read_parquet_schema_bytes`].
pub async fn read_parquet_schema_from<R: AsyncFileReader + Unpin + Send + 'static>(
    reader: R,
) -> Result<Schema, ConnectorError> {
    parquet_schema(reader).await
}

async fn parquet_schema<R: AsyncFileReader + Unpin + Send + 'static>(reader: R) -> Result<Schema, ConnectorError> {
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| map_parquet_error(e, "Failed to read Parquet metadata"))?;
    Ok(builder.schema().as_ref().clone())
}

/// Decode Parquet record batches from a response already held in memory.
pub async fn read_parquet_batches_bytes(data: Bytes, batch_size: usize) -> QueryOutput {
    parquet_batches(BytesAsyncReader::new(data), batch_size).await
}

/// Decode Parquet record batches through any random-access reader. The
/// counterpart to [`read_parquet_schema_from`].
pub async fn read_parquet_batches_from<R: AsyncFileReader + Unpin + Send + 'static>(
    reader: R,
    batch_size: usize,
) -> QueryOutput {
    parquet_batches(reader, batch_size).await
}

async fn parquet_batches<R: AsyncFileReader + Unpin + Send + 'static>(reader: R, batch_size: usize) -> QueryOutput {
    let stream = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| map_parquet_error(e, "Failed to open Parquet reader"))?
        .with_batch_size(batch_size)
        .build()
        .map_err(|e| map_parquet_error(e, "Failed to build Parquet reader"))?;

    Ok(Box::pin(stream.map(|batch| {
        batch.map_err(|e| map_parquet_error(e, "Parquet read error"))
    })))
}

/// The in-memory path has no `opendal` dependency to exercise, so it is
/// covered separately from the reader-based tests below.
#[cfg(test)]
mod bytes_tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;

    fn sample_parquet() -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    #[tokio::test]
    async fn test_parquet_bytes_roundtrip() {
        let data = sample_parquet();

        let schema = read_parquet_schema_bytes(data.clone()).await.unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");

        let batches: Vec<_> = read_parquet_batches_bytes(data, 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
        let ids = batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.value(2), 3);
    }

    /// Parquet seeks to the footer first, so batch_size only takes effect once
    /// random access over the buffer works.
    #[tokio::test]
    async fn test_parquet_bytes_respects_batch_size() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let ids: Vec<i32> = (0..100).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap();

        let mut buf = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let batches: Vec<_> = read_parquet_batches_bytes(Bytes::from(buf), 30)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 100);
        assert!(batches.len() >= 3, "batches: {}", batches.len());
    }

    /// A truncated file must be reported, not panic the slicing in
    /// `BytesAsyncReader`.
    fn testdata(filename: &str) -> Bytes {
        let path = format!("{}/testdata/{filename}", env!("CARGO_MANIFEST_DIR"));
        Bytes::from(std::fs::read(path).unwrap())
    }

    #[tokio::test]
    async fn test_parquet_schema_and_batches_from_file() {
        let schema = read_parquet_schema_bytes(testdata("sample.parquet")).await.unwrap();
        assert!(!schema.fields().is_empty());

        let batches: Vec<_> = read_parquet_batches_bytes(testdata("sample.parquet"), 1024)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0);
    }

    #[tokio::test]
    async fn test_parquet_bytes_truncated_input_errors() {
        let data = sample_parquet();
        let truncated = data.slice(0..data.len() / 2);
        assert!(read_parquet_schema_bytes(truncated).await.is_err());
    }

    /// A corrupt footer can point a column chunk past the end of the data.
    /// Every such range must come back short rather than panic.
    #[test]
    fn test_bytes_reader_slice_tolerates_out_of_range() {
        let reader = BytesAsyncReader::new(Bytes::from_static(b"0123456789"));

        assert_eq!(reader.slice(2..6), Bytes::from_static(b"2345"));
        // End past the data.
        assert_eq!(reader.slice(8..99), Bytes::from_static(b"89"));
        // Start past the data: `clamp` would panic here.
        assert!(reader.slice(50..99).is_empty());
        assert!(reader.slice(50..60).is_empty());
        // Inverted range. Built from values rather than written as a literal,
        // which clippy rejects outright.
        let (start, end) = (6u64, 2u64);
        assert!(reader.slice(start..end).is_empty());
    }
}
