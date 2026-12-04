//! Maps S3 HTTP responses to [`ConnectorError`].

use commons::api::errors::ConnectorError;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorBody {
    code: String,
}

/// Builds the error for a non-success response.
///
/// `body` is the response body, empty for a `HEAD`. It is parsed only for the
/// S3 error code; the rest is dropped, because an intermediate proxy may
/// return anything here and it must not reach clients.
pub fn map_response_error(status: u16, body: &str, context: &str, path: Option<&str>) -> ConnectorError {
    let code = error_code(body);
    tracing::error!(path, status, code, "{context}");

    match status {
        404 => ConnectorError::NotFound(match path {
            Some(p) => format!("'{p}' not found"),
            None => "object not found".to_string(),
        }),
        301 => ConnectorError::ConfigError(match path {
            Some(p) => format!("{context} '{p}': S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"),
            None => format!("{context}: S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"),
        }),
        401 | 403 => ConnectorError::ConnectionError(permission_denied_message(code.as_deref(), path)),
        _ => ConnectorError::IOError(match path {
            Some(p) => format!("{context} '{p}'"),
            None => context.to_string(),
        }),
    }
}

fn permission_denied_message(code: Option<&str>, path: Option<&str>) -> String {
    let target = path.map(|p| format!(" for '{p}'")).unwrap_or_default();
    match code {
        Some("InvalidAccessKeyId") => "the access key ID does not exist (InvalidAccessKeyId)".to_string(),
        Some("SignatureDoesNotMatch") => {
            "the request signature does not match, check the secret access key (SignatureDoesNotMatch)".to_string()
        },
        Some("AccessDenied") => format!("access denied{target}, the credentials lack permission (AccessDenied)"),
        Some(code) => format!("access denied{target} ({code})"),
        // HEAD responses have no body, so S3 cannot say why it refused.
        None => format!("access denied{target}, the credentials are invalid or lack permission"),
    }
}

/// The `<Code>` of an S3 error document, if the body is one.
///
/// The charset check keeps anything else — an HTML error page from a proxy,
/// say — out of the message built from it.
fn error_code(body: &str) -> Option<String> {
    let parsed: ErrorBody = quick_xml::de::from_str(body).ok()?;
    let code = parsed.code;
    let valid = !code.is_empty() && code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric());
    valid.then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_xml(code: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>stub</Message><RequestId>REQ1</RequestId></Error>"#
        )
    }

    fn message(error: ConnectorError) -> String {
        error.message().to_string()
    }

    #[test]
    fn not_found_names_the_path() {
        let error = map_response_error(404, "", "Failed to read", Some("data/a.csv"));
        assert!(matches!(error, ConnectorError::NotFound(_)));
        assert_eq!(message(error), "'data/a.csv' not found");
    }

    #[test]
    fn not_found_without_a_path() {
        assert_eq!(message(map_response_error(404, "", "ctx", None)), "object not found");
    }

    #[test]
    fn invalid_access_key_is_reported() {
        let error = map_response_error(403, &error_xml("InvalidAccessKeyId"), "ctx", None);
        assert!(matches!(error, ConnectorError::ConnectionError(_)));
        assert_eq!(message(error), "the access key ID does not exist (InvalidAccessKeyId)");
    }

    #[test]
    fn signature_mismatch_points_at_the_secret_key() {
        assert_eq!(
            message(map_response_error(
                403,
                &error_xml("SignatureDoesNotMatch"),
                "ctx",
                None
            )),
            "the request signature does not match, check the secret access key (SignatureDoesNotMatch)"
        );
    }

    #[test]
    fn access_denied_names_the_path() {
        assert_eq!(
            message(map_response_error(
                403,
                &error_xml("AccessDenied"),
                "ctx",
                Some("datasets/a.json")
            )),
            "access denied for 'datasets/a.json', the credentials lack permission (AccessDenied)"
        );
    }

    #[test]
    fn other_codes_are_passed_through() {
        assert_eq!(
            message(map_response_error(
                403,
                &error_xml("RequestTimeTooSkewed"),
                "ctx",
                Some("datasets/a.json")
            )),
            "access denied for 'datasets/a.json' (RequestTimeTooSkewed)"
        );
    }

    /// A bodiless 403, which is all S3 can send on a HEAD.
    #[test]
    fn empty_body_falls_back_to_a_generic_message() {
        assert_eq!(
            message(map_response_error(403, "", "ctx", None)),
            "access denied, the credentials are invalid or lack permission"
        );
    }

    /// A proxy's HTML error page must not be echoed back to the client.
    #[test]
    fn non_xml_body_is_not_echoed() {
        assert_eq!(
            message(map_response_error(
                403,
                "<html>internal-proxy-detail</html>",
                "ctx",
                None
            )),
            "access denied, the credentials are invalid or lack permission"
        );
    }

    /// A `<Code>` carrying punctuation or markup is rejected rather than
    /// interpolated into the message.
    #[test]
    fn malformed_code_is_rejected() {
        for code in ["", "a b", "<nested/>", "with-dash", &"x".repeat(65)] {
            assert_eq!(
                message(map_response_error(403, &error_xml(code), "ctx", None)),
                "access denied, the credentials are invalid or lack permission",
                "code: {code}"
            );
        }
    }

    #[test]
    fn other_statuses_are_io_errors() {
        let error = map_response_error(500, "", "Failed to read", Some("a.csv"));
        assert!(matches!(error, ConnectorError::IOError(_)));
        assert_eq!(message(error), "Failed to read 'a.csv'");
    }

    #[test]
    fn redirect_reports_an_endpoint_or_region_mismatch() {
        let error = map_response_error(301, "", "Failed to read", Some("data/a.csv"));
        assert!(matches!(error, ConnectorError::ConfigError(_)));
        assert_eq!(
            message(error),
            "Failed to read 'data/a.csv': S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"
        );
    }
}
