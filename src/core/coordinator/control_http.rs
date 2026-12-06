use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderMap, Method};

use super::{CredentialId, CredentialSnapshot, ExecutionError, PreparedRequest, failure};

/// Internal control operations retain credential selection and policy checks without generation billing.
pub struct ControlHttpRequest {
    pub method: Method,
    pub target: ControlHttpTarget,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub proxy_override: Option<Arc<str>>,
    pub pinned_credential: Option<CredentialId>,
    pub authorization: ControlAuthorization,
    pub projection: Option<super::ResponseTransform>,
}

pub enum ControlHttpTarget {
    Absolute(url::Url),
    XaiRelative { path: Arc<str> },
    MetaRelative { path: Arc<str> },
    CodexAlphaSearch { selection: super::ExecutionRequest },
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum ControlAuthorization {
    Credential,
    None,
}

impl From<PreparedRequest> for ControlHttpRequest {
    fn from(request: PreparedRequest) -> Self {
        Self {
            method: request.method,
            target: ControlHttpTarget::Absolute(request.url),
            headers: request.headers,
            body: request.body,
            proxy_override: request.proxy_override,
            pinned_credential: None,
            authorization: ControlAuthorization::Credential,
            projection: None,
        }
    }
}

impl ControlHttpRequest {
    pub(super) fn selection(&self) -> Option<&super::ExecutionRequest> {
        match &self.target {
            ControlHttpTarget::CodexAlphaSearch { selection } => Some(selection),
            _ => None,
        }
    }

    pub(super) fn path(&self) -> &str {
        match &self.target {
            ControlHttpTarget::Absolute(url) => url.path(),
            ControlHttpTarget::XaiRelative { path } | ControlHttpTarget::MetaRelative { path } => {
                path
            }
            ControlHttpTarget::CodexAlphaSearch { selection } => &selection.path,
        }
    }

    pub(crate) fn prepare(
        &self,
        credential: &CredentialSnapshot,
        upstream_model: &str,
    ) -> Result<PreparedRequest, ExecutionError> {
        let url = match &self.target {
            ControlHttpTarget::Absolute(url) => url.clone(),
            ControlHttpTarget::XaiRelative { path } => {
                if credential.provider.as_ref() != "xai" {
                    return Err(failure(
                        http::StatusCode::FORBIDDEN,
                        "scope_violation",
                        "Control operation requires an xAI credential",
                    ));
                }
                crate::providers::xai::control_url(credential, path)?
            }
            ControlHttpTarget::MetaRelative { path } => {
                if credential.provider.as_ref() != "meta" {
                    return Err(failure(
                        http::StatusCode::FORBIDDEN,
                        "scope_violation",
                        "Control operation requires a Meta credential",
                    ));
                }
                crate::providers::meta::control_url(credential, path)?
            }
            ControlHttpTarget::CodexAlphaSearch { .. } => {
                return crate::providers::codex::prepare_alpha_search(
                    credential,
                    upstream_model,
                    self.body.clone(),
                    self.headers.clone(),
                    self.proxy_override.clone(),
                );
            }
        };
        Ok(PreparedRequest {
            method: self.method.clone(),
            url,
            headers: self.headers.clone(),
            body: self.body.clone(),
            proxy_override: self.proxy_override.clone(),
        })
    }
}
