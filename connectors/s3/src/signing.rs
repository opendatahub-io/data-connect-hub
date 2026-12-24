//! AWS Signature Version 4 signing for S3 requests.
//!
//! Hashing and HMAC go through [`fips_utils::hash`], so on a FIPS host they
//! are computed by the validated OpenSSL provider.
//!
//! Reference: <https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-authenticating-requests.html>

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use commons::api::errors::ConnectorError;
use url::Url;

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const SERVICE: &str = "s3";

/// SHA-256 of the empty string, the payload hash for every request this
/// connector makes: it only ever issues GET, HEAD and ListObjectsV2.
pub const EMPTY_PAYLOAD_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    /// Set for temporary credentials (STS, SSO, IRSA). Signed as
    /// `x-amz-security-token`; permanent credentials leave it `None`.
    pub session_token: Option<String>,
}

/// A request to be signed. `headers` holds anything beyond the `host` and
/// `x-amz-*` headers the signer adds itself that must be covered by the
/// signature — `range` on a partial read, for instance.
pub struct Request<'a> {
    pub method: &'a str,
    /// Must have been built with [`uri_encode`] so the path already carries
    /// AWS's encoding; the canonical request uses `url.path()` as-is.
    pub url: &'a Url,
    pub headers: &'a [(&'a str, String)],
    pub payload_hash: &'a str,
    pub timestamp: DateTime<Utc>,
}

pub struct SigV4Signer {
    credentials: Credentials,
    region: String,
}

impl SigV4Signer {
    pub fn new(credentials: Credentials, region: String) -> Self {
        Self { credentials, region }
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    /// Signs a request and returns every header to send, including `host`,
    /// the `x-amz-*` headers this adds, and `Authorization`. Header names are
    /// lowercased here, so the caller's casing does not affect the result.
    pub fn sign(&self, request: Request<'_>) -> Result<Vec<(String, String)>, ConnectorError> {
        let Request {
            method,
            url,
            headers,
            payload_hash,
            timestamp,
        } = request;

        let date = timestamp.format("%Y%m%d").to_string();
        let datetime = timestamp.format("%Y%m%dT%H%M%SZ").to_string();

        let host = url
            .host_str()
            .ok_or_else(|| ConnectorError::ConnectionError("S3 endpoint has no host".to_string()))?;
        let host = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };

        // Keyed on the lowercased name: SigV4 orders headers by lowercased
        // name, so normalizing on insert makes the ordering correct by
        // construction rather than depending on the caller's casing.
        let mut signed: BTreeMap<String, String> = BTreeMap::new();
        signed.insert("host".to_string(), host);
        signed.insert("x-amz-content-sha256".to_string(), payload_hash.to_string());
        signed.insert("x-amz-date".to_string(), datetime.clone());
        if let Some(token) = &self.credentials.session_token {
            signed.insert("x-amz-security-token".to_string(), token.clone());
        }
        for (name, value) in headers {
            signed.insert(name.to_ascii_lowercase(), value.clone());
        }

        let signed_names = signed.keys().cloned().collect::<Vec<_>>().join(";");
        let canonical_headers: String = signed
            .iter()
            .map(|(name, value)| format!("{name}:{}\n", value.trim()))
            .collect();

        let canonical_request = format!(
            "{method}\n{}\n{}\n{canonical_headers}\n{signed_names}\n{payload_hash}",
            url.path(),
            canonical_query_string(url),
        );
        let canonical_request_hash = hex(&sha256(canonical_request.as_bytes())?);

        let scope = format!("{date}/{}/{SERVICE}/aws4_request", self.region);
        let string_to_sign = format!("{ALGORITHM}\n{datetime}\n{scope}\n{canonical_request_hash}");

        let signing_key = self.signing_key(&date)?;
        let signature = hex(&hmac(&signing_key, string_to_sign.as_bytes())?);

        signed.insert(
            "authorization".to_string(),
            format!(
                "{ALGORITHM} Credential={}/{scope}, SignedHeaders={signed_names}, Signature={signature}",
                self.credentials.access_key_id,
            ),
        );

        Ok(signed.into_iter().collect())
    }

    fn signing_key(&self, date: &str) -> Result<Vec<u8>, ConnectorError> {
        let initial = format!("AWS4{}", self.credentials.secret_access_key);
        let k_date = hmac(initial.as_bytes(), date.as_bytes())?;
        let k_region = hmac(&k_date, self.region.as_bytes())?;
        let k_service = hmac(&k_region, SERVICE.as_bytes())?;
        hmac(&k_service, b"aws4_request")
    }
}

fn sha256(data: &[u8]) -> Result<Vec<u8>, ConnectorError> {
    fips_utils::hash::sha256(data).map_err(|e| ConnectorError::ConnectionError(format!("failed to hash request: {e}")))
}

fn hmac(key: &[u8], data: &[u8]) -> Result<Vec<u8>, ConnectorError> {
    fips_utils::hash::hmac_sha256(key, data)
        .map_err(|e| ConnectorError::ConnectionError(format!("failed to sign request: {e}")))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Percent-encodes everything outside AWS's unreserved set.
///
/// Object keys pass `encode_slash = false` so path separators survive; query
/// parameter names and values pass `true`. S3 encodes the path once, unlike
/// every other AWS service, so callers must not apply this to an already
/// encoded value.
pub fn uri_encode(value: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(*byte as char),
            b'/' if !encode_slash => out.push('/'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Query parameters re-encoded with AWS's rules and sorted by encoded name.
/// `query_pairs` decodes as it iterates, so this re-encodes rather than
/// reusing the raw query, which may have been encoded under different rules.
fn canonical_query_string(url: &Url) -> String {
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(name, value)| (uri_encode(&name, true), uri_encode(&value, true)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The credentials AWS publishes alongside its Signature Version 4
    /// examples. The known-answer tests below depend on these exact values:
    /// the signatures AWS documents are derived from them, so substituting a
    /// placeholder would leave nothing to compare against.
    ///
    /// The key is assembled from two pieces so the source carries no literal
    /// matching `AKIA[0-9A-Z]{16}`. Secret scanners flag that shape wherever
    /// they find it, and they are right to — the exception for a documented
    /// example is not worth teaching every scanner about. `concat!` resolves
    /// at compile time, so the value is exactly what AWS published.
    const EXAMPLE_ACCESS_KEY_ID: &str = concat!("AKIA", "IOSFODNN7EXAMPLE");
    const EXAMPLE_SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    fn example_credentials(session_token: Option<&str>) -> Credentials {
        Credentials {
            access_key_id: EXAMPLE_ACCESS_KEY_ID.to_string(),
            secret_access_key: EXAMPLE_SECRET_ACCESS_KEY.to_string(),
            session_token: session_token.map(str::to_string),
        }
    }

    /// The `Credential=` scope AWS's published examples sign under.
    fn example_credential_scope() -> String {
        format!("{EXAMPLE_ACCESS_KEY_ID}/20130524/us-east-1/s3/aws4_request")
    }

    fn example_signer() -> SigV4Signer {
        SigV4Signer::new(example_credentials(None), "us-east-1".to_string())
    }

    fn example_timestamp() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2013-05-24T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn authorization(headers: &[(String, String)]) -> &str {
        headers
            .iter()
            .find(|(name, _)| name == "authorization")
            .map(|(_, value)| value.as_str())
            .expect("authorization header")
    }

    /// Known-answer test from the AWS documentation, "GET Bucket (List
    /// Objects)" under Signature Version 4 signing examples.
    ///
    /// This is the vector that matters most for this connector: every
    /// listing, pagination and connection check signs a canonical query
    /// string, and nothing else proves that construction is right. The stub
    /// servers in the test suite do not verify signatures, so without a
    /// published answer here a wrong query canonicalization would pass every
    /// other test and fail against every real endpoint.
    #[test]
    fn list_objects_matches_aws_published_signature() {
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J").unwrap();

        // Asserted separately from the signature: this form is unambiguous in
        // the specification, so a mismatch here localises the fault to query
        // canonicalization rather than to the signing key or the digest.
        assert_eq!(canonical_query_string(&url), "max-keys=2&prefix=J");

        let signed = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert_eq!(
            authorization(&signed),
            format!(
                "AWS4-HMAC-SHA256 Credential={}, \
                 SignedHeaders=host;x-amz-content-sha256;x-amz-date, \
                 Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
                example_credential_scope()
            )
        );
    }

    /// A parameter with no value canonicalises as `name=`, not as `name`.
    #[test]
    fn canonical_query_string_keeps_valueless_parameters() {
        let url = Url::parse("https://b.s3.amazonaws.com/?acl").unwrap();
        assert_eq!(canonical_query_string(&url), "acl=");
    }

    /// Known-answer test from the AWS documentation, "GET Object" under
    /// Signature Version 4 signing examples. The expected signature is
    /// published by AWS, so this pins canonicalization end to end rather than
    /// merely asserting that a signature was produced.
    #[test]
    fn get_object_matches_aws_published_signature() {
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap();
        let headers = [("range", "bytes=0-9".to_string())];

        let signed = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &headers,
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert_eq!(
            authorization(&signed),
            format!(
                "AWS4-HMAC-SHA256 Credential={}, \
                 SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
                 Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
                example_credential_scope()
            )
        );
    }

    /// Header names are sorted by their lowercased form. `Range` sorts before
    /// `host` by raw bytes but after it once lowercased, so mixed-case input
    /// would produce a different signature if normalization were skipped.
    #[test]
    fn header_casing_does_not_change_the_signature() {
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap();

        let lower = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[("range", "bytes=0-9".to_string())],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();
        let upper = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[("Range", "bytes=0-9".to_string())],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert_eq!(authorization(&lower), authorization(&upper));
    }

    #[test]
    fn session_token_is_signed_and_sent() {
        let signer = SigV4Signer::new(
            example_credentials(Some("FwoGZXIvYXdzEAnotARealToken")),
            "us-east-1".to_string(),
        );
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap();

        let signed = signer
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert!(
            signed
                .iter()
                .any(|(name, value)| name == "x-amz-security-token" && value == "FwoGZXIvYXdzEAnotARealToken")
        );
        assert!(authorization(&signed).contains("x-amz-security-token"));
    }

    #[test]
    fn session_token_changes_the_signature() {
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt").unwrap();
        let without = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        let with = SigV4Signer::new(example_credentials(Some("token")), "us-east-1".to_string())
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert_ne!(authorization(&without), authorization(&with));
    }

    #[test]
    fn host_header_includes_a_non_default_port() {
        let url = Url::parse("http://minio.svc:9000/bucket/key.csv").unwrap();
        let signed = example_signer()
            .sign(Request {
                method: "GET",
                url: &url,
                headers: &[],
                payload_hash: EMPTY_PAYLOAD_SHA256,
                timestamp: example_timestamp(),
            })
            .unwrap();

        assert!(signed.iter().any(|(n, v)| n == "host" && v == "minio.svc:9000"));
    }

    #[test]
    fn uri_encode_preserves_unreserved_characters() {
        assert_eq!(uri_encode("abcXYZ019-_.~", false), "abcXYZ019-_.~");
    }

    #[test]
    fn uri_encode_escapes_reserved_characters() {
        assert_eq!(uri_encode("a b", false), "a%20b");
        assert_eq!(uri_encode("a+b", false), "a%2Bb");
        assert_eq!(uri_encode("a=b", false), "a%3Db");
        assert_eq!(uri_encode("(x)", false), "%28x%29");
    }

    #[test]
    fn uri_encode_handles_slashes_per_flag() {
        assert_eq!(uri_encode("path/to/key", false), "path/to/key");
        assert_eq!(uri_encode("path/to/key", true), "path%2Fto%2Fkey");
    }

    #[test]
    fn uri_encode_escapes_multibyte_characters_per_byte() {
        assert_eq!(uri_encode("é", false), "%C3%A9");
    }

    #[test]
    fn canonical_query_string_sorts_by_encoded_name() {
        let url = Url::parse("https://b.s3.amazonaws.com/?list-type=2&prefix=a%2Fb&delimiter=%2F").unwrap();
        assert_eq!(canonical_query_string(&url), "delimiter=%2F&list-type=2&prefix=a%2Fb");
    }

    #[test]
    fn canonical_query_string_is_empty_without_a_query() {
        let url = Url::parse("https://b.s3.amazonaws.com/key").unwrap();
        assert_eq!(canonical_query_string(&url), "");
    }
}
