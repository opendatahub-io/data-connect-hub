use crate::utils::ConnectorsConfig;
use commons::api::connector::FlightConnector;
use commons::api::errors::ConnectorError;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
pub struct ConnectorsRegistry {
    pub connectors: HashMap<String, Arc<dyn FlightConnector>>,
    config: ConnectorsConfig,
}

impl ConnectorsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(mut self, config: ConnectorsConfig) -> Self {
        self.config = config;
        self
    }

    pub fn with_connector(mut self, connector: Arc<dyn FlightConnector>) -> Self {
        self.connectors.insert(connector.provider(), connector);
        self
    }

    pub fn get_connector(&self, provider: &str) -> Result<&Arc<dyn FlightConnector>, ConnectorError> {
        self.connectors.get(provider).ok_or(ConnectorError::ConfigError(format!(
            "no connector registered for provider '{}'",
            provider
        )))
    }

    pub fn get_supported_connectors(&self) -> Vec<Arc<dyn FlightConnector>> {
        self.connectors.values().cloned().collect()
    }

    pub fn read_timeout(&self, provider: &str) -> Duration {
        self.config.get(provider).read_timeout()
    }

    pub fn chunk_size(&self, provider: &str) -> usize {
        self.config.get(provider).chunk_size
    }
}
