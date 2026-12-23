//! Maps S3 HTTP responses to [`ConnectorError`].

use commons::api::errors::ConnectorError;
use serde::Deserialize;

use crate::client::is_aws_region;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorBody {
    code: String,
    region: Option<String>,
}

/// The region the request was signed for, the bucket's region as AWS
/// reported it in the `x-amz-bucket-region` header, if it did, and the region
/// named by the endpoint, if it is an AWS S3 endpoint.
#[derive(Debug, Clone, Copy)]
pub struct Regions<'a> {
    pub signed: &'a str,
    pub bucket: Option<&'a str>,
    pub endpoint: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub enum ResponseBody<'a> {
    Head,
    Text(&'a str),
    Unreadable,
}

/// Builds the error for a non-success response.
///
/// A body is parsed only for the S3 error code and region; the rest is
/// dropped, because an intermediate proxy may return anything here and it
/// must not reach clients.
pub fn map_response_error(
    status: u16,
    body: ResponseBody<'_>,
    regions: Regions<'_>,
    context: &str,
    path: Option<&str>,
) -> ConnectorError {
    let ErrorDetails { code, region } = match body {
        ResponseBody::Text(text) => error_details(text),
        ResponseBody::Head | ResponseBody::Unreadable => ErrorDetails::default(),
    };
    let bucket_region = regions
        .bucket
        .filter(|region| is_aws_region(region))
        .map(str::to_string)
        .or(region);
    tracing::error!(
        path,
        status,
        code,
        bucket_region,
        signed_region = regions.signed,
        endpoint_region = regions.endpoint,
        "{context}"
    );

    match status {
        400 => region_refusal(
            code.as_deref(),
            matches!(body, ResponseBody::Head),
            bucket_region.as_deref(),
            regions.signed,
            regions.endpoint,
        )
        .map_or_else(
            || io_error(context, path),
            |reason| {
                let target = path.map(|p| format!(" '{p}'")).unwrap_or_default();
                ConnectorError::ConfigError(format!(
                    "{context}{target}: {reason}; check AWS_DEFAULT_REGION and the endpoint"
                ))
            },
        ),
        404 => ConnectorError::NotFound(match path {
            Some(p) => format!("'{p}' not found"),
            None => "object not found".to_string(),
        }),
        301 => ConnectorError::ConfigError(match path {
            Some(p) => format!("{context} '{p}': S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"),
            None => format!("{context}: S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"),
        }),
        401 | 403 => ConnectorError::ConnectionError(permission_denied_message(code.as_deref(), path)),
        _ => io_error(context, path),
    }
}

fn io_error(context: &str, path: Option<&str>) -> ConnectorError {
    ConnectorError::IOError(match path {
        Some(p) => format!("{context} '{p}'"),
        None => context.to_string(),
    })
}

/// Why a 400 points at the region configuration, or `None` if it does not.
///
/// A request signed for the wrong region gets `AuthorizationHeaderMalformed`
/// on a `GET`, and on a `HEAD` a bare 400 whose only clue is the bucket region
/// header. A `GET` body that is empty or not an S3 error document, such as a
/// proxy's error page, is no such clue. Neither is about the region when the
/// bucket is in the region the request was signed for, since a server may
/// send its region on every response.
///
/// A bucket in an opt-in region answers a request sent to another region's
/// endpoint with `IllegalLocationConstraintException` rather than a redirect,
/// which on a `HEAD` leaves only the bucket region header. That header points
/// at the endpoint only when the signing region matches it; otherwise the
/// signing region is the first thing wrong, endpoint or not. Without the
/// header, an AWS endpoint in another region than the signing one is still a
/// misconfiguration, whichever of the two is wrong.
fn region_refusal(
    code: Option<&str>,
    head: bool,
    bucket_region: Option<&str>,
    signed_region: &str,
    endpoint_region: Option<&str>,
) -> Option<String> {
    let found = bucket_region
        .map(|region| format!(" (the bucket is in '{region}')"))
        .unwrap_or_default();
    match code {
        Some("IllegalLocationConstraintException" | "IncorrectEndpoint") => {
            Some(format!("the bucket is in a different region than the endpoint{found}"))
        },
        None if head
            && bucket_region == Some(signed_region)
            && endpoint_region.is_some_and(|endpoint| bucket_region != Some(endpoint)) =>
        {
            Some(format!("the bucket is in a different region than the endpoint{found}"))
        },
        _ if bucket_region == Some(signed_region) => None,
        Some("AuthorizationHeaderMalformed") if bucket_region.is_some() => {
            Some(format!("the request was signed for the wrong region{found}"))
        },
        Some("AuthorizationHeaderMalformed") => Some(
            "S3 rejected the authorization header (AuthorizationHeaderMalformed), most likely because the region is wrong"
                .to_string(),
        ),
        None if head && bucket_region.is_some() => {
            Some(format!("the request was signed for the wrong region{found}"))
        },
        None if head => endpoint_region
            .filter(|endpoint| *endpoint != signed_region)
            .map(|endpoint| format!("the request was signed for '{signed_region}' but the endpoint is in '{endpoint}'")),
        _ => None,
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

#[derive(Debug, Default)]
struct ErrorDetails {
    code: Option<String>,
    region: Option<String>,
}

/// The `<Code>` and `<Region>` of an S3 error document, if the body is one.
///
/// The charset checks keep anything else — an HTML error page from a proxy,
/// say — out of the message built from them.
fn error_details(body: &str) -> ErrorDetails {
    let Ok(parsed) = quick_xml::de::from_str::<ErrorBody>(body) else {
        return ErrorDetails::default();
    };
    let code = parsed.code;
    let valid = !code.is_empty() && code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric());
    ErrorDetails {
        code: valid.then_some(code),
        region: parsed.region.filter(|region| is_aws_region(region)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_xml(code: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>stub</Message><RequestId>REQ1</RequestId></Error>"#
        )
    }

    fn error_xml_with_region(code: &str, region: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>stub</Message><Region>{region}</Region><RequestId>REQ1</RequestId></Error>"#
        )
    }

    fn regions(bucket: Option<&str>) -> Regions<'_> {
        Regions {
            signed: "us-east-1",
            bucket,
            endpoint: None,
        }
    }

    fn message(error: ConnectorError) -> String {
        error.message().to_string()
    }

    #[test]
    fn not_found_names_the_path() {
        let error = map_response_error(
            404,
            ResponseBody::Head,
            regions(None),
            "Failed to read",
            Some("data/a.csv"),
        );
        assert!(matches!(error, ConnectorError::NotFound(_)));
        assert_eq!(message(error), "'data/a.csv' not found");
    }

    #[test]
    fn not_found_without_a_path() {
        assert_eq!(
            message(map_response_error(404, ResponseBody::Head, regions(None), "ctx", None)),
            "object not found"
        );
    }

    #[test]
    fn invalid_access_key_is_reported() {
        let error = map_response_error(
            403,
            ResponseBody::Text(&error_xml("InvalidAccessKeyId")),
            regions(None),
            "ctx",
            None,
        );
        assert!(matches!(error, ConnectorError::ConnectionError(_)));
        assert_eq!(message(error), "the access key ID does not exist (InvalidAccessKeyId)");
    }

    #[test]
    fn signature_mismatch_points_at_the_secret_key() {
        assert_eq!(
            message(map_response_error(
                403,
                ResponseBody::Text(&error_xml("SignatureDoesNotMatch")),
                regions(None),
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
                ResponseBody::Text(&error_xml("AccessDenied")),
                regions(None),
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
                ResponseBody::Text(&error_xml("RequestTimeTooSkewed")),
                regions(None),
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
            message(map_response_error(403, ResponseBody::Head, regions(None), "ctx", None)),
            "access denied, the credentials are invalid or lack permission"
        );
    }

    /// A proxy's HTML error page must not be echoed back to the client.
    #[test]
    fn non_xml_body_is_not_echoed() {
        assert_eq!(
            message(map_response_error(
                403,
                ResponseBody::Text("<html>internal-proxy-detail</html>"),
                regions(None),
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
                message(map_response_error(
                    403,
                    ResponseBody::Text(&error_xml(code)),
                    regions(None),
                    "ctx",
                    None
                )),
                "access denied, the credentials are invalid or lack permission",
                "code: {code}"
            );
        }
    }

    #[test]
    fn other_statuses_are_io_errors() {
        let error = map_response_error(500, ResponseBody::Head, regions(None), "Failed to read", Some("a.csv"));
        assert!(matches!(error, ConnectorError::IOError(_)));
        assert_eq!(message(error), "Failed to read 'a.csv'");
    }

    fn config_error_message(error: ConnectorError) -> String {
        match error {
            ConnectorError::ConfigError(message) => message,
            other => panic!("expected ConfigError, got {other:?}"),
        }
    }

    #[test]
    fn authorization_header_malformed_without_a_region_suspects_the_region() {
        let body = error_xml("AuthorizationHeaderMalformed");
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&body),
                regions(None),
                "S3 connection check failed",
                None
            )),
            "S3 connection check failed: S3 rejected the authorization header (AuthorizationHeaderMalformed), most likely because the region is wrong; check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn wrong_signing_region_names_the_bucket_region_from_the_header() {
        let body = error_xml("AuthorizationHeaderMalformed");
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&body),
                regions(Some("us-east-2")),
                "Failed to read",
                Some("data/a.csv")
            )),
            "Failed to read 'data/a.csv': the request was signed for the wrong region (the bucket is in 'us-east-2'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    /// AWS names the expected region in the error document's `<Region>`.
    #[test]
    fn wrong_signing_region_names_the_bucket_region_from_the_body() {
        let body = error_xml_with_region("AuthorizationHeaderMalformed", "eu-west-1");
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&body),
                regions(None),
                "ctx",
                None
            )),
            "ctx: the request was signed for the wrong region (the bucket is in 'eu-west-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn header_region_wins_over_the_body_region() {
        let body = error_xml_with_region("AuthorizationHeaderMalformed", "eu-west-1");
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&body),
                regions(Some("us-west-2")),
                "ctx",
                None
            )),
            "ctx: the request was signed for the wrong region (the bucket is in 'us-west-2'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    /// All a `HEAD` gets back is the status and the bucket's region.
    #[test]
    fn bodiless_400_with_another_bucket_region_is_a_region_mismatch() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Head,
                regions(Some("eu-west-1")),
                "Cannot read",
                Some("a.bin")
            )),
            "Cannot read 'a.bin': the request was signed for the wrong region (the bucket is in 'eu-west-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    /// A server that sends its region on every response says nothing about
    /// why it refused a request signed for that very region.
    #[test]
    fn refusal_for_the_signed_region_is_not_a_region_mismatch() {
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Head,
                regions(Some("us-east-1")),
                "Cannot read",
                Some("a.bin")
            ),
            ConnectorError::IOError(_)
        ));
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Text(&error_xml("AuthorizationHeaderMalformed")),
                regions(Some("us-east-1")),
                "ctx",
                None
            ),
            ConnectorError::IOError(_)
        ));
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Text(&error_xml_with_region("AuthorizationHeaderMalformed", "us-east-1")),
                regions(None),
                "ctx",
                None
            ),
            ConnectorError::IOError(_)
        ));
    }

    /// Only a `HEAD` leaves the header as the sole clue; a `GET` that S3
    /// refuses carries an error document.
    #[test]
    fn unparsable_body_with_another_bucket_region_stays_an_io_error() {
        for body in ["<html>Bad Request</html>", "<Error><Code>", "plain text"] {
            assert!(
                matches!(
                    map_response_error(400, ResponseBody::Text(body), regions(Some("us-east-2")), "ctx", None),
                    ConnectorError::IOError(_)
                ),
                "body: {body}"
            );
        }
    }

    #[test]
    fn blank_get_body_with_another_bucket_region_stays_an_io_error() {
        for body in ["", " \n"] {
            assert!(
                matches!(
                    map_response_error(400, ResponseBody::Text(body), regions(Some("us-east-2")), "ctx", None),
                    ConnectorError::IOError(_)
                ),
                "body: {body:?}"
            );
        }
    }

    /// A `GET` body cut off in transit is not the bodiless `HEAD` answer.
    #[test]
    fn unread_body_with_another_bucket_region_stays_an_io_error() {
        assert!(matches!(
            map_response_error(400, ResponseBody::Unreadable, regions(Some("us-east-2")), "ctx", None),
            ConnectorError::IOError(_)
        ));
    }

    #[test]
    fn unread_body_keeps_the_status_mapping() {
        assert!(matches!(
            map_response_error(404, ResponseBody::Unreadable, regions(None), "ctx", Some("a.csv")),
            ConnectorError::NotFound(_)
        ));
        assert!(matches!(
            map_response_error(403, ResponseBody::Unreadable, regions(None), "ctx", None),
            ConnectorError::ConnectionError(_)
        ));
        assert!(matches!(
            map_response_error(400, ResponseBody::Unreadable, regions(Some("us-east-1")), "ctx", None),
            ConnectorError::IOError(_)
        ));
    }

    fn endpoint_regions(bucket: Option<&'static str>, endpoint: Option<&'static str>) -> Regions<'static> {
        Regions {
            signed: "ap-east-1",
            bucket,
            endpoint,
        }
    }

    /// An opt-in region bucket reached through another region's endpoint,
    /// with the request signed for the bucket's own region.
    #[test]
    fn head_to_another_regions_endpoint_is_a_config_error() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Head,
                endpoint_regions(Some("ap-east-1"), Some("us-east-1")),
                "Cannot read",
                Some("a.bin")
            )),
            "Cannot read 'a.bin': the bucket is in a different region than the endpoint (the bucket is in 'ap-east-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn head_400_without_a_conflicting_endpoint_region_stays_an_io_error() {
        for regions in [
            endpoint_regions(Some("ap-east-1"), None),
            endpoint_regions(Some("ap-east-1"), Some("ap-east-1")),
            endpoint_regions(None, Some("ap-east-1")),
            endpoint_regions(None, None),
        ] {
            assert!(
                matches!(
                    map_response_error(400, ResponseBody::Head, regions, "ctx", None),
                    ConnectorError::IOError(_)
                ),
                "{regions:?}"
            );
        }
    }

    #[test]
    fn head_400_without_a_bucket_region_reports_the_endpoint_conflict() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Head,
                endpoint_regions(None, Some("us-east-1")),
                "Cannot read",
                Some("a.bin")
            )),
            "Cannot read 'a.bin': the request was signed for 'ap-east-1' but the endpoint is in 'us-east-1'; check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn get_400_without_a_bucket_region_ignores_the_endpoint_conflict() {
        for body in [ResponseBody::Text(""), ResponseBody::Unreadable] {
            assert!(
                matches!(
                    map_response_error(400, body, endpoint_regions(None, Some("us-east-1")), "ctx", None),
                    ConnectorError::IOError(_)
                ),
                "{body:?}"
            );
        }
    }

    /// The endpoint check applies to `HEAD` only; a `GET` carries an error code.
    #[test]
    fn get_400_with_a_conflicting_endpoint_region_follows_the_error_code() {
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Text(&error_xml("InvalidArgument")),
                endpoint_regions(Some("ap-east-1"), Some("us-east-1")),
                "ctx",
                None
            ),
            ConnectorError::IOError(_)
        ));
    }

    /// With the default endpoint, the endpoint region is the signing region,
    /// so a different bucket region means the signing region is wrong.
    #[test]
    fn wrong_signing_region_wins_over_the_endpoint() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Head,
                endpoint_regions(Some("us-east-2"), Some("ap-east-1")),
                "ctx",
                None
            )),
            "ctx: the request was signed for the wrong region (the bucket is in 'us-east-2'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn region_comparison_is_exact() {
        let error = map_response_error(
            400,
            ResponseBody::Head,
            Regions {
                signed: "US-EAST-2",
                bucket: Some("us-east-2"),
                endpoint: None,
            },
            "ctx",
            None,
        );
        assert!(matches!(error, ConnectorError::ConfigError(_)), "{error:?}");
    }

    #[test]
    fn bucket_in_another_region_than_the_endpoint_is_a_config_error() {
        for code in ["IllegalLocationConstraintException", "IncorrectEndpoint"] {
            assert_eq!(
                config_error_message(map_response_error(
                    400,
                    ResponseBody::Text(&error_xml(code)),
                    regions(None),
                    "Failed to read",
                    Some("a.csv")
                )),
                "Failed to read 'a.csv': the bucket is in a different region than the endpoint; check AWS_DEFAULT_REGION and the endpoint",
                "code: {code}"
            );
        }
    }

    /// The endpoint, not the signing region, is what disagrees with the
    /// bucket here, so the match between those two does not clear it.
    #[test]
    fn bucket_in_another_region_than_the_endpoint_names_the_bucket_region() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&error_xml("IllegalLocationConstraintException")),
                regions(Some("us-east-1")),
                "ctx",
                None
            )),
            "ctx: the bucket is in a different region than the endpoint (the bucket is in 'us-east-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn sovereign_cloud_bucket_region_is_reported() {
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Head,
                regions(Some("eusc-de-east-1")),
                "Cannot read",
                Some("a.bin")
            )),
            "Cannot read 'a.bin': the request was signed for the wrong region (the bucket is in 'eusc-de-east-1'); check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn malformed_bucket_regions_are_ignored() {
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Head,
                regions(Some("<script>")),
                "Cannot read",
                Some("a.bin")
            ),
            ConnectorError::IOError(_)
        ));
        let body = error_xml_with_region("AuthorizationHeaderMalformed", "not a region");
        assert_eq!(
            config_error_message(map_response_error(
                400,
                ResponseBody::Text(&body),
                regions(Some("not a region")),
                "ctx",
                None
            )),
            "ctx: S3 rejected the authorization header (AuthorizationHeaderMalformed), most likely because the region is wrong; check AWS_DEFAULT_REGION and the endpoint"
        );
    }

    #[test]
    fn other_400s_stay_io_errors() {
        assert!(matches!(
            map_response_error(
                400,
                ResponseBody::Text(&error_xml("InvalidArgument")),
                regions(Some("us-east-2")),
                "ctx",
                None
            ),
            ConnectorError::IOError(_)
        ));
        assert!(matches!(
            map_response_error(400, ResponseBody::Head, regions(None), "ctx", None),
            ConnectorError::IOError(_)
        ));
    }

    #[test]
    fn redirect_reports_an_endpoint_or_region_mismatch() {
        let error = map_response_error(
            301,
            ResponseBody::Head,
            regions(None),
            "Failed to read",
            Some("data/a.csv"),
        );
        assert!(matches!(error, ConnectorError::ConfigError(_)));
        assert_eq!(
            message(error),
            "Failed to read 'data/a.csv': S3 redirected the request; check the endpoint and AWS_DEFAULT_REGION"
        );
    }
}
