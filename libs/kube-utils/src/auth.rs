use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec};
use k8s_openapi::api::authorization::v1::{ResourceAttributes, SubjectAccessReview, SubjectAccessReviewSpec};
use kube::api::PostParams;
use kube::{Api, Client};
use moka::future::Cache;
use ossl::digest::{DigestAlg, OsslDigest};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, warn};

/// hash_token derives the token-cache key from a bearer token. The token is
/// hashed rather than stored so the cache never retains raw credentials for
/// the cache TTL, and SHA-256 is used because the key must be
/// collision-resistant: two distinct tokens sharing a key would be served
/// each other's TokenReview result. The digest is computed by the same
/// process-wide OpenSSL library context rustls uses, so on a FIPS-mode host
/// it is served by the validated FIPS provider rather than a statically
/// linked Rust implementation.
fn hash_token(token: &str) -> Result<[u8; 32], AuthError> {
    let mut digest = OsslDigest::new(rustls_ossl::osslctx(), DigestAlg::Sha2_256, None)
        .map_err(|e| AuthError::Internal(format!("initializing SHA-256 failed: {e}")))?;
    digest
        .update(token.as_bytes())
        .map_err(|e| AuthError::Internal(format!("hashing token failed: {e}")))?;
    let mut key = [0u8; 32];
    digest
        .finalize(&mut key)
        .map_err(|e| AuthError::Internal(format!("finalizing token hash failed: {e}")))?;
    Ok(key)
}

#[derive(Error, Debug, Clone)]
pub enum AuthError {
    #[error("Unauthenticated: {0}")]
    Unauthenticated(String),
    #[error("Forbidden: {0}")]
    Forbidden(String),
    #[error("TokenReview API call failed: {0}")]
    TokenReviewError(String),
    #[error("SubjectAccessReview API call failed: {0}")]
    AccessReviewError(String),
    #[error("Internal auth error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuthInfo {
    pub username: String,
    pub groups: Vec<String>,
}

/// KubeAuthClient authenticates bearer tokens via TokenReview and authorizes
/// requests via SubjectAccessReview, caching both for the configured TTL.
/// Rejected tokens are cached too, so revocations may take up to the TTL to
/// take effect.
pub struct KubeAuthClient {
    client: Client,
    token_review_audiences: Vec<String>,
    /// Keyed by a SHA-256 digest of the bearer token; both successful and
    /// failed TokenReview results are cached.
    token_cache: Cache<[u8; 32], Result<AuthInfo, AuthError>>,
    sar_cache: Cache<String, bool>,
}

const API_GROUP: &str = "dataconnecthub.opendatahub.io";

impl KubeAuthClient {
    /// new builds a client from an existing kube Client. `cache_ttl` bounds
    /// how long authentication and authorization results are cached.
    pub fn new(client: Client, cache_ttl: Duration, token_review_audiences: Vec<String>) -> Self {
        Self {
            client,
            token_review_audiences,
            token_cache: Cache::builder().time_to_live(cache_ttl).max_capacity(10_000).build(),
            sar_cache: Cache::builder().time_to_live(cache_ttl).max_capacity(10_000).build(),
        }
    }

    /// try_default builds a client from the in-cluster or kubeconfig
    /// environment.
    pub async fn try_default(cache_ttl: Duration, token_review_audiences: Vec<String>) -> Result<Self, kube::Error> {
        let client = Client::try_default().await?;
        Ok(Self::new(client, cache_ttl, token_review_audiences))
    }

    /// authenticate resolves a bearer token to the authenticated user via
    /// TokenReview, requiring a matching audience when audiences are
    /// configured. Results, including rejections, are cached for the
    /// configured TTL.
    pub async fn authenticate(&self, token: &str) -> Result<AuthInfo, AuthError> {
        let client = self.client.clone();
        let token_owned = token.to_string();
        let audiences = self.token_review_audiences.clone();
        let cache_key = hash_token(token)?;

        self.token_cache
            .try_get_with(cache_key, async move {
                debug!("Performing TokenReview");
                let review = TokenReview {
                    spec: TokenReviewSpec {
                        token: token_owned,
                        audiences: Some(audiences.clone()),
                    },
                    ..Default::default()
                };

                let api: Api<TokenReview> = Api::all(client);
                let result = api
                    .create(&PostParams::default(), &review)
                    .await
                    .map_err(|e| AuthError::TokenReviewError(e.to_string()))?;

                let status = result
                    .status
                    .ok_or(AuthError::Internal("TokenReview returned no status".into()))?;

                if !status.authenticated.unwrap_or(false) {
                    let reason = status.error.unwrap_or_else(|| "token not authenticated".into());
                    warn!("TokenReview rejected: {reason}");
                    return Ok(Err(AuthError::Unauthenticated(reason)));
                }

                if !has_compatible_audience(&audiences, status.audiences.as_deref()) {
                    warn!(
                        "TokenReview rejected: no compatible audience returned (requested={audiences:?}, returned={:?})",
                        status.audiences
                    );
                    return Ok(Err(AuthError::Unauthenticated("token audience mismatch".into())));
                }

                let user = status
                    .user
                    .ok_or(AuthError::Internal("TokenReview returned no user info".into()))?;

                let info = AuthInfo {
                    username: user.username.unwrap_or_default(),
                    groups: user.groups.unwrap_or_default(),
                };
                debug!("TokenReview authenticated user: {}", info.username);
                Ok(Ok(info))
            })
            .await
            .map_err(|e: Arc<AuthError>| e.as_ref().clone())?
    }

    /// authorize checks that the requesting user holds `verb` on the DCH
    /// `resource` (in the `dataconnecthub.opendatahub.io` API group) in the
    /// tenant namespace.
    pub async fn authorize(
        &self,
        auth_info: &AuthInfo,
        tenant_id: &str,
        resource: &str,
        verb: &str,
    ) -> Result<(), AuthError> {
        let key = resource_cache_key(auth_info, tenant_id, resource, verb);
        let spec = resource_review_spec(auth_info, tenant_id, resource, verb);
        let client = self.client.clone();

        let allowed = self
            .sar_cache
            .try_get_with(key, async move {
                if let Some(attrs) = spec.resource_attributes.as_ref() {
                    debug!(
                        "Performing SubjectAccessReview for user={} namespace={} resource={} verb={}",
                        spec.user.as_deref().unwrap_or_default(),
                        attrs.namespace.as_deref().unwrap_or_default(),
                        attrs.resource.as_deref().unwrap_or_default(),
                        attrs.verb.as_deref().unwrap_or_default()
                    );
                }
                let sar = SubjectAccessReview {
                    spec,
                    ..Default::default()
                };

                let api: Api<SubjectAccessReview> = Api::all(client);
                let result = api
                    .create(&PostParams::default(), &sar)
                    .await
                    .map_err(|e| AuthError::AccessReviewError(e.to_string()))?;

                let status = result
                    .status
                    .ok_or_else(|| AuthError::Internal("SAR returned no status".into()))?;

                debug!("SubjectAccessReview result: allowed={}", status.allowed);
                Ok(status.allowed)
            })
            .await
            .map_err(|e: Arc<AuthError>| e.as_ref().clone())?;

        if allowed {
            Ok(())
        } else {
            Err(AuthError::Forbidden(format!(
                "access denied for {resource} in namespace {tenant_id}"
            )))
        }
    }

    /// authorize_secret checks that the requesting user (not the service's own
    /// identity) may read the named secret in the tenant namespace. It exists
    /// so services that resolve a connection's `credentials_ref` on a user's
    /// behalf cannot act as a confused deputy for secrets the user cannot
    /// read directly.
    pub async fn authorize_secret(
        &self,
        auth_info: &AuthInfo,
        tenant_id: &str,
        secret_name: &str,
    ) -> Result<(), AuthError> {
        let key = secret_cache_key(auth_info, tenant_id, secret_name);
        let spec = secret_review_spec(auth_info, tenant_id, secret_name);
        let client = self.client.clone();

        let allowed = self
            .sar_cache
            .try_get_with(key, async move {
                let secret_name = spec
                    .resource_attributes
                    .as_ref()
                    .and_then(|a| a.name.clone())
                    .unwrap_or_default();
                debug!(
                    "Performing SubjectAccessReview for user={} namespace={} secret={}",
                    spec.user.as_deref().unwrap_or_default(),
                    spec.resource_attributes
                        .as_ref()
                        .and_then(|a| a.namespace.clone())
                        .unwrap_or_default(),
                    secret_name
                );
                let sar = SubjectAccessReview {
                    spec,
                    ..Default::default()
                };

                let api: Api<SubjectAccessReview> = Api::all(client);
                let result = api
                    .create(&PostParams::default(), &sar)
                    .await
                    .map_err(|e| AuthError::AccessReviewError(e.to_string()))?;

                let status = result
                    .status
                    .ok_or_else(|| AuthError::Internal("SAR returned no status".into()))?;

                debug!("SubjectAccessReview result: allowed={}", status.allowed);
                Ok(status.allowed)
            })
            .await
            .map_err(|e: Arc<AuthError>| e.as_ref().clone())?;

        if allowed {
            Ok(())
        } else {
            Err(AuthError::Forbidden(format!(
                "access denied for secret {secret_name} in namespace {tenant_id}"
            )))
        }
    }
}

fn resource_cache_key(auth_info: &AuthInfo, tenant_id: &str, resource: &str, verb: &str) -> String {
    format!(
        "resource:{}:{:?}:{}:{}:{}",
        auth_info.username, auth_info.groups, tenant_id, resource, verb
    )
}

fn resource_review_spec(auth_info: &AuthInfo, tenant_id: &str, resource: &str, verb: &str) -> SubjectAccessReviewSpec {
    SubjectAccessReviewSpec {
        user: Some(auth_info.username.clone()),
        groups: Some(auth_info.groups.clone()),
        resource_attributes: Some(ResourceAttributes {
            namespace: Some(tenant_id.to_string()),
            verb: Some(verb.to_string()),
            group: Some(API_GROUP.into()),
            resource: Some(resource.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn secret_cache_key(auth_info: &AuthInfo, tenant_id: &str, secret_name: &str) -> String {
    format!(
        "secret:{}:{:?}:{}:secrets:get:{}",
        auth_info.username, auth_info.groups, tenant_id, secret_name
    )
}

fn secret_review_spec(auth_info: &AuthInfo, tenant_id: &str, secret_name: &str) -> SubjectAccessReviewSpec {
    SubjectAccessReviewSpec {
        user: Some(auth_info.username.clone()),
        groups: Some(auth_info.groups.clone()),
        resource_attributes: Some(ResourceAttributes {
            namespace: Some(tenant_id.to_string()),
            verb: Some("get".into()),
            group: Some("".into()),
            resource: Some("secrets".into()),
            name: Some(secret_name.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn has_compatible_audience(requested: &[String], returned: Option<&[String]>) -> bool {
    // An empty request list is not a bypass: TokenReview then validates the
    // token against the apiserver's own audiences, so there is nothing more
    // to filter here.
    if requested.is_empty() {
        return true;
    }

    returned
        .unwrap_or_default()
        .iter()
        .any(|audience| requested.iter().any(|candidate| candidate == audience))
}

#[cfg(test)]
mod tests {
    use super::{AuthInfo, has_compatible_audience, resource_review_spec, secret_review_spec};

    fn auth_info() -> AuthInfo {
        AuthInfo {
            username: "system:serviceaccount:tenant-a:dch-test-user".to_string(),
            groups: vec!["system:serviceaccounts".to_string()],
        }
    }

    #[test]
    fn accepts_any_returned_audience_when_none_requested() {
        // With no requested audiences the apiserver has already enforced its
        // default audience, so rejecting here would break valid tokens.
        let returned = vec!["https://kubernetes.default.svc".to_string()];

        assert!(has_compatible_audience(&[], Some(returned.as_slice())));
        assert!(has_compatible_audience(&[], None));
    }

    #[test]
    fn rejects_authenticated_response_without_returned_audience() {
        let requested = vec!["https://kubernetes.default.svc".to_string()];

        assert!(!has_compatible_audience(&requested, None));
    }

    #[test]
    fn rejects_authenticated_response_without_matching_audience() {
        let requested = vec!["https://kubernetes.default.svc".to_string()];
        let returned = vec!["https://other-audience".to_string()];

        assert!(!has_compatible_audience(&requested, Some(returned.as_slice())));
    }

    #[test]
    fn accepts_authenticated_response_with_matching_audience() {
        let requested = vec!["https://kubernetes.default.svc".to_string()];
        let returned = vec![
            "https://other-audience".to_string(),
            "https://kubernetes.default.svc".to_string(),
        ];

        assert!(has_compatible_audience(&requested, Some(returned.as_slice())));
    }

    #[test]
    fn secret_review_spec_targets_named_secret_in_core_group() {
        let spec = secret_review_spec(&auth_info(), "tenant-a", "db-secret");

        let attrs = spec.resource_attributes.expect("resource attributes");
        assert_eq!(attrs.namespace.as_deref(), Some("tenant-a"));
        assert_eq!(attrs.verb.as_deref(), Some("get"));
        assert_eq!(attrs.group.as_deref(), Some(""));
        assert_eq!(attrs.resource.as_deref(), Some("secrets"));
        assert_eq!(attrs.name.as_deref(), Some("db-secret"));
        assert_eq!(
            spec.user.as_deref(),
            Some("system:serviceaccount:tenant-a:dch-test-user")
        );
        assert_eq!(spec.groups, Some(vec!["system:serviceaccounts".to_string()]));
    }

    #[test]
    fn resource_review_spec_targets_dch_resource_in_tenant() {
        let spec = resource_review_spec(&auth_info(), "tenant-a", "data-store", "get");

        let attrs = spec.resource_attributes.expect("resource attributes");
        assert_eq!(attrs.namespace.as_deref(), Some("tenant-a"));
        assert_eq!(attrs.verb.as_deref(), Some("get"));
        assert_eq!(attrs.group.as_deref(), Some("dataconnecthub.opendatahub.io"));
        assert_eq!(attrs.resource.as_deref(), Some("data-store"));
        assert_eq!(attrs.name, None);
        assert_eq!(
            spec.user.as_deref(),
            Some("system:serviceaccount:tenant-a:dch-test-user")
        );
        assert_eq!(spec.groups, Some(vec!["system:serviceaccounts".to_string()]));
    }

    #[test]
    fn resource_cache_key_scopes_by_resource_and_verb() {
        let store_get = super::resource_cache_key(&auth_info(), "tenant-a", "data-store", "get");
        let conn_get = super::resource_cache_key(&auth_info(), "tenant-a", "data-connections", "get");
        let store_create = super::resource_cache_key(&auth_info(), "tenant-a", "data-store", "create");
        let other_tenant = super::resource_cache_key(&auth_info(), "tenant-b", "data-store", "get");

        assert_ne!(store_get, conn_get);
        assert_ne!(store_get, store_create);
        assert_ne!(store_get, other_tenant);
    }

    #[test]
    fn secret_review_spec_scopes_cache_key_by_secret_name() {
        let first = super::secret_cache_key(&auth_info(), "tenant-a", "db-secret");
        let second = super::secret_cache_key(&auth_info(), "tenant-a", "other-secret");
        let other_tenant = super::secret_cache_key(&auth_info(), "tenant-b", "db-secret");

        assert_ne!(first, second);
        assert_ne!(first, other_tenant);
    }

    #[test]
    fn secret_cache_key_scopes_by_groups() {
        // A cached decision for one group set must not answer for another:
        // the same user may gain or lose access through group membership.
        let with_group = super::secret_cache_key(&auth_info(), "tenant-a", "db-secret");
        let without_group = super::secret_cache_key(
            &AuthInfo {
                groups: Vec::new(),
                ..auth_info()
            },
            "tenant-a",
            "db-secret",
        );

        assert_ne!(with_group, without_group);
    }

    #[test]
    fn secret_cache_key_is_namespaced_apart_from_resource_cache_keys() {
        // authorize() and authorize_secret() share one cache, so their key
        // families must be structurally disjoint even when a secret name
        // collides with a resource name and the verb matches.
        let secret_key = super::secret_cache_key(&auth_info(), "tenant-a", "secrets");
        let resource_key = super::resource_cache_key(&auth_info(), "tenant-a", "secrets", "get");

        assert!(secret_key.starts_with("secret:"));
        assert!(resource_key.starts_with("resource:"));
        assert_ne!(secret_key, resource_key);
    }

    #[test]
    fn token_cache_key_is_sha256_of_token() {
        // Pinning the algorithm matters: a weaker or truncated digest would
        // reintroduce token cache collisions, where one token would be
        // served another token's TokenReview result.
        assert_eq!(
            super::hash_token("a").expect("OpenSSL SHA-256"),
            [
                0xca, 0x97, 0x81, 0x12, 0xca, 0x1b, 0xbd, 0xca, 0xfa, 0xc2, 0x31, 0xb3, 0x9a, 0x23, 0xdc, 0x4d, 0xa7,
                0x86, 0xef, 0xf8, 0x14, 0x7c, 0x4e, 0x72, 0xb9, 0x80, 0x77, 0x85, 0xaf, 0xee, 0x48, 0xbb
            ]
        );
    }

    #[test]
    fn token_cache_keys_differ_for_distinct_tokens() {
        let first = super::hash_token("token-a").expect("OpenSSL SHA-256");
        let second = super::hash_token("token-b").expect("OpenSSL SHA-256");
        assert_ne!(first, second);
    }
}
