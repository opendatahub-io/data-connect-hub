use crate::flight::audit::{AuditContext, CallerIdentity, PendingAudit, RpcRequestId};
use commons::api::{X_REMOTE_USER, X_REQUEST_ID, X_TENANT_ID};
use commons::utils::audit::AuditConfig;
use http::header::AUTHORIZATION;
use http_body::Body;
use kube_utils::auth::{AuthError, KubeAuthClient};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tonic::Status;
use tower::{Layer, Service};
use tracing::{debug, warn};

const HEALTH_PATH_PREFIX: &str = "/grpc.health.v1.Health/";
const DO_ACTION_PATH: &str = "/arrow.flight.protocol.FlightService/DoAction";
const BEARER_PREFIX: &str = "Bearer ";
/// DCH resource guarding data reads; per ADR-0001, every Flight call requires `get` on it.
const DATA_STORE_RESOURCE: &str = "data-store";
const DATA_STORE_VERB: &str = "get";

/// UnauthenticatedAction marks a DoAction that reached dispatch without a
/// bearer token. `allow_readiness` carries the `allow_unauthenticated_readiness`
/// auth setting so the handler can admit anonymous readiness probes on custom
/// connector Flight services without the service itself touching auth config.
#[derive(Clone, Copy)]
pub(crate) struct UnauthenticatedAction {
    pub(crate) allow_readiness: bool,
}

#[derive(Clone)]
pub struct AuthLayer {
    auth_service: Arc<KubeAuthClient>,
    trusted_rest_principal: String,
    allow_unauthenticated_readiness: bool,
    audit: AuditConfig,
}

impl AuthLayer {
    pub fn new(
        auth_service: Arc<KubeAuthClient>,
        trusted_rest_principal: String,
        allow_unauthenticated_readiness: bool,
        audit: AuditConfig,
    ) -> Self {
        Self {
            auth_service,
            trusted_rest_principal,
            allow_unauthenticated_readiness,
            audit,
        }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuthMiddleware {
            inner,
            auth_service: self.auth_service.clone(),
            trusted_rest_principal: self.trusted_rest_principal.clone(),
            allow_unauthenticated_readiness: self.allow_unauthenticated_readiness,
            audit: self.audit,
        }
    }
}

#[derive(Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    auth_service: Arc<KubeAuthClient>,
    trusted_rest_principal: String,
    allow_unauthenticated_readiness: bool,
    audit: AuditConfig,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for AuthMiddleware<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Body + Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<ReqBody>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let auth_service = self.auth_service.clone();
        let trusted_rest_principal = self.trusted_rest_principal.clone();
        let allow_unauthenticated_readiness = self.allow_unauthenticated_readiness;
        let audit = self.audit;

        Box::pin(async move {
            let started = Instant::now();
            let path = req.uri().path();
            if path.starts_with(HEALTH_PATH_PREFIX) {
                return inner.call(req).await;
            }
            let mut authentication_audit = pending_auth_audit(audit, &req, None, started);

            let token = match extract_bearer_token(&req) {
                Some(t) => t.to_string(),
                None => {
                    if allows_tokenless_request(path) {
                        authentication_audit.transfer_to_stream();
                        let mut req = req;
                        let identity = CallerIdentity {
                            actor: "anonymous".to_string(),
                            caller_principal: "anonymous".to_string(),
                            parent_request_id: None,
                        };
                        if let Some(state) = req.extensions().get::<Arc<crate::flight::audit::RpcAuditState>>() {
                            state.set_identity(identity.clone());
                        }
                        req.extensions_mut().insert(UnauthenticatedAction {
                            allow_readiness: allow_unauthenticated_readiness,
                        });
                        req.extensions_mut().insert(identity);
                        return inner.call(req).await;
                    }
                    warn!("Invalid or missing Authorization header");
                    let status = Status::unauthenticated("invalid or missing bearer token");
                    authentication_audit.complete(Some(&status));
                    return Ok(grpc_error_response(status));
                },
            };

            let tenant_id = req
                .headers()
                .get(X_TENANT_ID)
                .and_then(|v| v.to_str().ok())
                .filter(|value| !value.is_empty())
                .map(str::to_string);

            let auth_info = match auth_service.authenticate(&token).await {
                Ok(info) => info,
                Err(e) => {
                    let status = auth_error_to_status(&e);
                    authentication_audit.complete(Some(&status));
                    return Ok(grpc_error_response(status));
                },
            };
            let identity = caller_identity(&req, &auth_info.username, &trusted_rest_principal);
            if let Some(state) = req.extensions().get::<Arc<crate::flight::audit::RpcAuditState>>() {
                state.set_identity(identity.clone());
            }
            authentication_audit.transfer_to_stream();
            let mut authorization_audit = pending_auth_audit(audit, &req, Some(&auth_info.username), started);

            if tenant_id.is_none() {
                let status = Status::permission_denied("x-tenant-id header is required");
                authorization_audit.complete(Some(&status));
                return Ok(grpc_error_response(status));
            }

            if let Some(tenant_id) = tenant_id
                && let Err(e) = auth_service
                    .authorize(&auth_info, &tenant_id, DATA_STORE_RESOURCE, DATA_STORE_VERB)
                    .await
            {
                let status = auth_error_to_status(&e);
                authorization_audit.complete(Some(&status));
                return Ok(grpc_error_response(status));
            }
            authorization_audit.transfer_to_stream();

            debug!("Authenticated user={} for path={}", auth_info.username, path);

            let mut req = req;
            req.extensions_mut().insert(identity);

            inner.call(req).await
        })
    }
}

fn caller_identity<B>(req: &http::Request<B>, principal: &str, trusted_principal: &str) -> CallerIdentity {
    let trusted = !trusted_principal.is_empty() && principal == trusted_principal;
    let actor = trusted
        .then(|| header_value(req, X_REMOTE_USER))
        .flatten()
        .unwrap_or_else(|| principal.to_string());
    let parent_request_id = trusted
        .then(|| header_value(req, X_REQUEST_ID))
        .flatten()
        .filter(|value| uuid::Uuid::parse_str(value).is_ok());
    CallerIdentity {
        actor,
        caller_principal: principal.to_string(),
        parent_request_id,
    }
}

fn header_value<B>(req: &http::Request<B>, key: &'static str) -> Option<String> {
    req.headers()
        .get(key)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn pending_auth_audit<B>(
    audit: AuditConfig,
    req: &http::Request<B>,
    principal: Option<&str>,
    started: Instant,
) -> PendingAudit {
    let principal = principal.unwrap_or("unknown");
    let context = AuditContext {
        request_id: req
            .extensions()
            .get::<RpcRequestId>()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        parent_request_id: None,
        actor: principal.to_string(),
        caller_principal: principal.to_string(),
        tenant_id: header_value(req, X_TENANT_ID).unwrap_or_default(),
        resource_id: None,
        query: None,
        state: req
            .extensions()
            .get::<Arc<crate::flight::audit::RpcAuditState>>()
            .cloned(),
    };
    let mut config = audit;
    config.enabled = config.enabled && is_audited_path(req.uri().path());
    PendingAudit::new(config, context, "flight_server", "authenticate", started)
}

fn is_audited_path(path: &str) -> bool {
    matches!(path, DO_ACTION_PATH | "/arrow.flight.protocol.FlightService/DoGet")
}

fn allows_tokenless_request(path: &str) -> bool {
    path == DO_ACTION_PATH
}

fn extract_bearer_token<B>(req: &http::Request<B>) -> Option<&str> {
    req.headers()
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix(BEARER_PREFIX)
}

fn auth_error_to_status(e: &AuthError) -> Status {
    match e {
        AuthError::Unauthenticated(msg) => Status::unauthenticated(msg),
        AuthError::Forbidden(msg) => Status::permission_denied(msg),
        AuthError::TokenReviewError(_) => {
            warn!("{e}");
            Status::internal("token verification failed")
        },
        AuthError::AccessReviewError(_) => {
            warn!("{e}");
            Status::internal("authorization check failed")
        },
        AuthError::Internal(msg) => {
            warn!("{e}");
            Status::internal(msg)
        },
    }
}

fn grpc_error_response<ResBody: Default>(status: Status) -> http::Response<ResBody> {
    status.into_http()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRUSTED: &str = "system:serviceaccount:dch:rest";

    #[test]
    fn trusted_rest_principal_forwards_actor_and_parent_request() {
        let parent = uuid::Uuid::new_v4().to_string();
        let request = http::Request::builder()
            .header(X_REMOTE_USER, "alice")
            .header(X_REQUEST_ID, &parent)
            .body(())
            .unwrap();

        let identity = caller_identity(&request, TRUSTED, TRUSTED);

        assert_eq!(identity.actor, "alice");
        assert_eq!(identity.caller_principal, TRUSTED);
        assert_eq!(identity.parent_request_id.as_deref(), Some(parent.as_str()));
    }

    #[test]
    fn untrusted_principal_cannot_spoof_actor_or_parent_request() {
        let request = http::Request::builder()
            .header(X_REMOTE_USER, "alice")
            .header(X_REQUEST_ID, uuid::Uuid::new_v4().to_string())
            .body(())
            .unwrap();

        let identity = caller_identity(&request, "direct-user", TRUSTED);

        assert_eq!(identity.actor, "direct-user");
        assert_eq!(identity.caller_principal, "direct-user");
        assert_eq!(identity.parent_request_id, None);
    }

    #[test]
    fn anonymous_discovery_does_not_use_forwarded_identity_headers() {
        let request = http::Request::builder()
            .header(X_REMOTE_USER, "spoofed-user")
            .header(X_REQUEST_ID, uuid::Uuid::new_v4().to_string())
            .body(())
            .unwrap();

        let identity = caller_identity(&request, "anonymous", "");

        assert_eq!(identity.actor, "anonymous");
        assert_eq!(identity.caller_principal, "anonymous");
        assert_eq!(identity.parent_request_id, None);
    }

    #[test]
    fn trusted_principal_ignores_invalid_parent_request_id() {
        let request = http::Request::builder()
            .header(X_REQUEST_ID, "not-a-uuid")
            .body(())
            .unwrap();

        let identity = caller_identity(&request, TRUSTED, TRUSTED);

        assert_eq!(identity.actor, TRUSTED);
        assert_eq!(identity.parent_request_id, None);
    }

    #[test]
    fn auth_failure_auditing_excludes_discovery_rpcs() {
        assert!(is_audited_path(DO_ACTION_PATH));
        assert!(is_audited_path("/arrow.flight.protocol.FlightService/DoGet"));
        assert!(!is_audited_path("/arrow.flight.protocol.FlightService/GetFlightInfo"));
        assert!(!is_audited_path("/arrow.flight.protocol.FlightService/ListActions"));
        assert!(!is_audited_path("/grpc.health.v1.Health/Check"));
    }

    #[test]
    fn only_do_action_can_reach_action_level_authentication_without_a_token() {
        assert!(allows_tokenless_request(DO_ACTION_PATH));
        assert!(!allows_tokenless_request("/arrow.flight.protocol.FlightService/DoGet"));
        assert!(!allows_tokenless_request(
            "/arrow.flight.protocol.FlightService/GetFlightInfo"
        ));
        assert!(!allows_tokenless_request(
            "/arrow.flight.protocol.FlightService/ListActions"
        ));
    }
}
