use commons::api::errors::ConnectorError;
use opendal::ErrorKind;

/// The raw error is only logged: its text carries the request URI and
/// response headers, which must not reach clients.
pub fn map_opendal_error(e: &opendal::Error, context: &str, path: Option<&str>) -> ConnectorError {
    tracing::error!(path, error = %e, "{context}");
    match e.kind() {
        ErrorKind::NotFound => ConnectorError::NotFound(match path {
            Some(p) => format!("'{p}' not found"),
            None => "object not found".to_string(),
        }),
        ErrorKind::PermissionDenied => ConnectorError::ConnectionError(permission_denied_message(e, path)),
        _ => ConnectorError::IOError(match path {
            Some(p) => format!("{context} '{p}'"),
            None => context.to_string(),
        }),
    }
}

fn permission_denied_message(e: &opendal::Error, path: Option<&str>) -> String {
    let target = path.map(|p| format!(" for '{p}'")).unwrap_or_default();
    match s3_error_code(e) {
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

// opendal does not expose the S3 error code; it only embeds the Debug output
// of its parsed `S3Error` in the message. The charset check keeps raw
// response bodies (used when XML parsing fails) out of client messages.
fn s3_error_code(e: &opendal::Error) -> Option<&str> {
    let rest = e.message().strip_prefix("S3Error { code: \"")?;
    let code = &rest[..rest.find('"')?];
    let valid = !code.is_empty() && code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric());
    valid.then_some(code)
}
