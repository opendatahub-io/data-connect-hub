use crate::api::errors::ConnectorError;

/// Trusts every certificate in a PEM bundle such as a `CA_CERT` credential.
///
/// A blank bundle returns the builder untouched, leaving the default trust
/// store in place: `CA_CERT` is optional, and an unset optional credential
/// reaches a connector as an empty string rather than as an absent key.
pub fn add_root_certificates(
    mut builder: reqwest::ClientBuilder,
    ca_pem: &str,
) -> Result<reqwest::ClientBuilder, ConnectorError> {
    if ca_pem.trim().is_empty() {
        return Ok(builder);
    }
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

    /// An unset optional `CA_CERT` arrives as an empty string. Treating it as
    /// a bundle holding no certificate would fail the connection instead of
    /// falling through to the default trust store.
    #[test]
    fn test_add_root_certificates_ignores_blank_input() {
        for blank in ["", "   ", "\n", " \r\n "] {
            assert!(
                add_root_certificates(reqwest::Client::builder(), blank).is_ok(),
                "blank bundle {blank:?} must leave the default trust store in place"
            );
        }
    }
}
