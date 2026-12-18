use crate::api::ResourceMetadata;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The name prefix the dc-controller's kustomize rendering applies to every
/// deployed Service. Registration URLs must point at the Service derived
/// from the registration's own name and namespace, so no registrant-chosen
/// host can capture the service-account tokens that the registration audit
/// and the discovery probe send to this URL (CWE-522).
const SERVICE_NAME_PREFIX: &str = "dch-";

#[derive(Deserialize, Serialize, Clone)]
pub struct FlightService {
    pub name: String,
    pub namespace: String,
    pub external_url: String,
    pub internal_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supported_connectors: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub connector_capabilities: HashMap<String, Vec<String>>,
    pub status: FlightServiceStatus,
}

impl FlightService {
    /// validate_internal_url checks that internal_url points at the
    /// in-cluster Service this registration claims: https with the host
    /// `dch-{name}.{namespace}.svc` (the `.cluster.local` suffix and any
    /// port are allowed). Any other host is rejected because the URL
    /// receives the caller's service-account token, so it must be the
    /// deterministic controller-derived Service name rather than a
    /// registrant-selected host.
    pub fn validate_internal_url(&self) -> Result<(), String> {
        let expected = format!("{SERVICE_NAME_PREFIX}{}.{}.svc", self.name, self.namespace);
        let expected_fqdn = format!("{expected}.cluster.local");
        let parsed =
            url::Url::parse(&self.internal_url).map_err(|error| format!("internal_url is not a valid URL: {error}"))?;
        if parsed.scheme() != "https" {
            return Err(format!("internal_url must use https, not {}", parsed.scheme()));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "internal_url has no host".to_string())?;
        if host != expected && host != expected_fqdn {
            return Err(format!(
                "internal_url host must be {expected} (or {expected_fqdn}), not {host}"
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize, Clone, Default)]
pub struct FlightServiceStatus {
    pub ready: bool,
}

#[derive(Deserialize, Serialize, Clone)]
pub struct FlightServiceResource {
    pub metadata: ResourceMetadata,
    pub resource: FlightService,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(internal_url: &str) -> FlightService {
        FlightService {
            name: "default-dcs-flight".to_string(),
            namespace: "dch-services".to_string(),
            external_url: internal_url.to_string(),
            internal_url: internal_url.to_string(),
            supported_connectors: vec![],
            connector_capabilities: Default::default(),
            status: FlightServiceStatus { ready: true },
        }
    }

    #[test]
    fn accepts_the_derived_service_host() {
        service("https://dch-default-dcs-flight.dch-services.svc:8443")
            .validate_internal_url()
            .unwrap();
        service("https://dch-default-dcs-flight.dch-services.svc.cluster.local:8443")
            .validate_internal_url()
            .unwrap();
        service("https://dch-default-dcs-flight.dch-services.svc")
            .validate_internal_url()
            .unwrap();
    }

    #[test]
    fn rejects_other_hosts_and_schemes() {
        let error = service("http://dch-default-dcs-flight.dch-services.svc:8443")
            .validate_internal_url()
            .unwrap_err();
        assert!(error.contains("https"), "scheme check failed: {error}");

        let error = service("https://attacker.example:8443")
            .validate_internal_url()
            .unwrap_err();
        assert!(
            error.contains("must be dch-default-dcs-flight.dch-services.svc"),
            "{error}"
        );

        let error = service("https://dch-other-name.dch-services.svc:8443")
            .validate_internal_url()
            .unwrap_err();
        assert!(
            error.contains("must be dch-default-dcs-flight.dch-services.svc"),
            "{error}"
        );

        let error = service("not a url").validate_internal_url().unwrap_err();
        assert!(error.contains("not a valid URL"), "{error}");
    }
}
