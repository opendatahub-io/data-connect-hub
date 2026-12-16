use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use commons::api::connections::{DataConnectionResource, DataFormat};
use commons::api::connector::{
    CredentialsResolver, DataReader, FlightConnector, Query, QueryOptions, QueryOutput, TableInfo,
};
use commons::api::errors::ConnectorError;

const PROVIDER: &str = "sample";
const TABLE_NAME: &str = "sample_data";

/// The factory half of a connector: given a connection (with its
/// credentials), produce a [`DataReader`] that talks to that data source.
pub struct SampleConnector;

#[async_trait::async_trait]
impl FlightConnector for SampleConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "Serves a small static table; a starting point for custom connectors".to_string()
    }

    fn supported_formats(&self) -> Vec<DataFormat> {
        // Add DataFormat::Binary if your source also serves files/objects.
        vec![DataFormat::Tabular]
    }

    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        // The sample resolves credentials the way a real connector would but
        // does not connect anywhere; it logs only the URI's length, never its
        // value.
        let credentials = credentials_resolver.resolve(data_connection).await?;
        match credentials.get("URI") {
            Some(uri) => tracing::info!(
                connection.id = %data_connection.metadata.id,
                connection.name = %data_connection.resource.name,
                uri_length = uri.len(),
                "URI credential found in connection credentials; value not logged"
            ),
            None => tracing::info!(
                connection.id = %data_connection.metadata.id,
                connection.name = %data_connection.resource.name,
                "URI credential not found in connection credentials"
            ),
        }
        Ok(Arc::new(SampleReader::new(data_connection.resource.name.clone())))
    }
}

/// The data-access half of a connector: describe queries and stream their
/// results as Arrow `RecordBatch`es.
pub struct SampleReader {
    connection_name: String,
}

impl SampleReader {
    /// Creates a reader bound to one connection.
    pub fn new(connection_name: String) -> Self {
        Self { connection_name }
    }

    fn table_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]))
    }

    fn record_batch(&self, schema: SchemaRef) -> Result<RecordBatch, ConnectorError> {
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let messages: ArrayRef = Arc::new(StringArray::from(vec![
            "hello from the sample connector".to_string(),
            format!("served for connection '{}'", self.connection_name),
            "replace these rows with data from your source".to_string(),
        ]));

        RecordBatch::try_new(schema, vec![ids, messages]).map_err(|e| ConnectorError::SQLError(e.to_string()))
    }
}

#[async_trait::async_trait]
impl DataReader for SampleReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        // A real connector asks its data source to describe the query and
        // maps the result columns to Arrow types. The sample ignores the
        // query text and always returns the static table's schema.
        tracing::debug!(query_length = query.len(), "Describing sample connector query");
        Ok(Arc::new(Query::new(query.to_string(), Self::table_schema())))
    }

    async fn read_tabular(&self, query: Arc<Query>, _options: &QueryOptions) -> QueryOutput {
        // A real connector runs `query.query` against its data source and
        // streams rows in `RecordBatch`es of at most `options.batch_size`
        // rows instead of collecting the whole result in memory. The
        // sample yields a single batch built from static data.
        let batch = self.record_batch(Arc::clone(&query.schema))?;
        tracing::debug!(rows = batch.num_rows(), "Reading sample connector data");
        Ok(Box::pin(futures::stream::iter(vec![Ok(batch)])))
    }

    async fn check_connection(&self) -> Result<(), ConnectorError> {
        // A real connector runs a cheap round-trip here, e.g. SELECT 1.
        tracing::debug!("Checking sample connector connection");
        Ok(())
    }

    async fn list_tables(
        &self,
        _table_name_filter: Option<&str>,
        include_schema: bool,
    ) -> Result<Vec<TableInfo>, ConnectorError> {
        tracing::debug!(include_schema, "Listing sample connector tables");
        let table_schema = if include_schema {
            Self::table_schema().as_ref().clone()
        } else {
            Schema::empty()
        };

        Ok(vec![TableInfo {
            catalog: self.connection_name.clone(),
            schema_name: "main".to_string(),
            table_name: TABLE_NAME.to_string(),
            table_type: "TABLE".to_string(),
            table_schema,
        }])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use commons::api::ResourceMetadata;
    use commons::api::connections::{CredentialsRef, DataConnection, DataConnectionStatus};
    use futures::StreamExt;

    use super::*;

    fn reader() -> SampleReader {
        SampleReader::new("my-connection".to_string())
    }

    struct StaticResolver {
        credentials: HashMap<String, String>,
    }

    #[async_trait::async_trait]
    impl CredentialsResolver for StaticResolver {
        async fn resolve(
            &self,
            _connection: &DataConnectionResource,
        ) -> Result<HashMap<String, String>, ConnectorError> {
            Ok(self.credentials.clone())
        }
    }

    fn resolver_with(pairs: &[(&str, &str)]) -> StaticResolver {
        StaticResolver {
            credentials: pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        }
    }

    fn connection_resource() -> DataConnectionResource {
        DataConnectionResource {
            metadata: ResourceMetadata {
                id: "conn-1".to_string(),
                tenant_id: Some("tenant-1".to_string()),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            },
            resource: DataConnection {
                name: "my-connection".to_string(),
                description: None,
                data_connection_type_id: "type-1".to_string(),
                format: DataFormat::Tabular,
                credentials_ref: CredentialsRef {
                    secret: "my-secret".to_string(),
                },
                properties: HashMap::new(),
            },
            status: DataConnectionStatus::default(),
        }
    }

    #[tokio::test]
    async fn get_reader_serves_the_connection_when_uri_is_present() {
        let resolver = resolver_with(&[("URI", "sample://user@sample-host:1234/db")]);

        let reader = SampleConnector
            .get_reader(&connection_resource(), &resolver)
            .await
            .unwrap();

        assert_eq!(reader.provider(), PROVIDER);
        let tables = reader.list_tables(None, false).await.unwrap();
        assert_eq!(tables[0].catalog, "my-connection");
    }

    #[tokio::test]
    async fn get_reader_serves_the_connection_when_uri_is_absent() {
        let resolver = resolver_with(&[]);

        let reader = SampleConnector
            .get_reader(&connection_resource(), &resolver)
            .await
            .unwrap();

        assert_eq!(reader.provider(), PROVIDER);
    }

    #[tokio::test]
    async fn schema_returns_the_static_table_schema() {
        let query = reader().schema("SELECT * FROM sample_data").await.unwrap();

        assert_eq!(query.query, "SELECT * FROM sample_data");
        assert_eq!(query.schema.fields().len(), 2);
        assert_eq!(query.schema.field(0).name(), "id");
        assert_eq!(*query.schema.field(0).data_type(), DataType::Int64);
        assert_eq!(query.schema.field(1).name(), "message");
        assert_eq!(*query.schema.field(1).data_type(), DataType::Utf8);
    }

    #[tokio::test]
    async fn read_tabular_streams_a_single_batch() {
        let reader = reader();
        let query = reader.schema("SELECT * FROM sample_data").await.unwrap();

        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();

        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn list_tables_reports_the_static_table() {
        let tables = reader().list_tables(None, true).await.unwrap();

        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].catalog, "my-connection");
        assert_eq!(tables[0].table_name, "sample_data");
        assert_eq!(tables[0].table_schema.fields().len(), 2);
    }

    #[tokio::test]
    async fn check_connection_succeeds() {
        reader().check_connection().await.unwrap();
    }
}
