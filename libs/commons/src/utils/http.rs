use crate::api::errors::ConnectorError;

pub fn parse_http_or_https_uri(raw_uri: &str, credential_key: &str) -> Result<url::Url, ConnectorError> {
    let parsed_uri = url::Url::parse(raw_uri)
        .map_err(|e| ConnectorError::ConfigError(format!("Invalid '{credential_key}' credential: {e}")))?;
    if !matches!(parsed_uri.scheme(), "http" | "https") {
        return Err(ConnectorError::ConfigError(format!(
            "'{credential_key}' credential must use http:// or https://, got {}",
            parsed_uri.scheme()
        )));
    }
    Ok(parsed_uri)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_http_or_https_uri_accepts_http() {
        let url = parse_http_or_https_uri("http://example.com:9200", "URI").unwrap();
        assert_eq!(url.to_string(), "http://example.com:9200/");
    }

    #[test]
    fn test_parse_http_or_https_uri_accepts_https() {
        let url = parse_http_or_https_uri("https://example.com:9200", "URI").unwrap();
        assert_eq!(url.to_string(), "https://example.com:9200/");
    }

    #[test]
    fn test_parse_http_or_https_uri_rejects_other_schemes() {
        let error = parse_http_or_https_uri("ftp://example.com", "URI").unwrap_err();
        assert!(
            error.to_string().contains("must use http:// or https://, got ftp"),
            "{error}"
        );
    }

    #[test]
    fn test_parse_http_or_https_uri_rejects_malformed_uri() {
        let error = parse_http_or_https_uri("https://", "URI").unwrap_err();
        assert!(error.to_string().contains("Invalid 'URI' credential"), "{error}");
    }
}
