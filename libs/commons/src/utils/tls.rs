use crate::api::errors::ConnectorError;

/// Trusts every certificate in a PEM bundle such as a `CA_CERT` credential.
pub fn add_root_certificates(
    mut builder: reqwest::ClientBuilder,
    ca_pem: &str,
) -> Result<reqwest::ClientBuilder, ConnectorError> {
    // from_pem keeps only the first certificate under native-tls.
    let certs = reqwest::tls::Certificate::from_pem_bundle(ca_pem.as_bytes())
        .map_err(|e| ConnectorError::ConnectionError(format!("Invalid CA certificate: {e}")))?;
    if certs.is_empty() {
        return Err(ConnectorError::ConnectionError(
            "Invalid CA certificate: no certificate found".to_string(),
        ));
    }
    for cert in certs {
        builder = builder.add_root_certificate(cert);
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_add_root_certificates_trusts_every_ca_in_bundle() {
        let server = test_support::spawn_https_server_issued_by_second_ca().await;
        let client = add_root_certificates(reqwest::Client::builder(), &server.ca_bundle_pem)
            .unwrap()
            .build()
            .unwrap();

        let response = client
            .get(&server.url)
            .send()
            .await
            .expect("server issued by the second CA in the bundle must be trusted");
        assert!(response.status().is_success(), "status: {}", response.status());
    }

    #[test]
    fn test_add_root_certificates_rejects_input_without_certificate() {
        let err = add_root_certificates(reqwest::Client::builder(), "not a PEM certificate").unwrap_err();
        assert!(err.to_string().contains("Invalid CA certificate"), "{err}");
    }
}
