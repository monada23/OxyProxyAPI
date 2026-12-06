use super::adapters::PluginAdapter;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{fmt, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct TranslationInput<'a> {
    pub from: &'a str,
    pub to: &'a str,
    pub model: &'a str,
    pub original_request: &'a [u8],
    pub request: &'a [u8],
    pub body: Bytes,
    pub stream: bool,
}

#[derive(Clone)]
pub struct TranslationHooks {
    active: Arc<[Arc<PluginAdapter>]>,
    skip_origin: Arc<str>,
}

impl fmt::Debug for TranslationHooks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TranslationHooks")
            .field("active_plugins", &self.active.len())
            .field("skip_origin", &self.skip_origin)
            .finish()
    }
}

impl TranslationHooks {
    pub fn new(active: Arc<[Arc<PluginAdapter>]>) -> Self {
        Self {
            active,
            skip_origin: Arc::from(""),
        }
    }

    /// Nested executions skip only their initiating plugin.
    pub fn except(&self, origin: &str) -> Self {
        Self {
            active: self.active.clone(),
            skip_origin: Arc::from(origin.trim()),
        }
    }

    pub(crate) fn has_request_normalizer(&self) -> bool {
        // Activity may change after this query, so inspect registration only.
        self.active.iter().any(|adapter| {
            adapter.native.id() != self.skip_origin.as_ref()
                && adapter
                    .registration
                    .capabilities
                    .get("request_normalizer")
                    .and_then(Value::as_bool)
                    == Some(true)
        })
    }

    pub async fn normalize_request(
        &self,
        mut input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
        input.to = input.from;
        self.normalize(input, cancel, "request.normalize", false)
            .await
    }

    pub async fn translate_request(
        &self,
        input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Option<Bytes> {
        self.translate(input, cancel, "request.translate", false)
            .await
    }

    pub async fn normalize_response_before(
        &self,
        mut input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
        input.to = input.from;
        self.normalize(input, cancel, "response.normalize_before", true)
            .await
    }

    pub async fn translate_response(
        &self,
        input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Option<Bytes> {
        self.translate(input, cancel, "response.translate", true)
            .await
    }

    pub async fn normalize_response_after(
        &self,
        mut input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
        input.from = input.to;
        self.normalize(input, cancel, "response.normalize_after", true)
            .await
    }

    async fn normalize(
        &self,
        input: TranslationInput<'_>,
        cancel: CancellationToken,
        method: &'static str,
        response: bool,
    ) -> Bytes {
        let mut body = input.body.clone();
        for adapter in self.active.iter() {
            if !adapter.is_active()
                || adapter.native.id() == self.skip_origin.as_ref()
                || adapter
                    .registration
                    .capabilities
                    .get(match method {
                        "request.normalize" => "request_normalizer",
                        "response.normalize_before" => "response_before_translator",
                        _ => "response_after_translator",
                    })
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                continue;
            }
            match adapter
                .invoke(
                    cancel.clone(),
                    method,
                    transform_request(&input, &body, response),
                )
                .await
            {
                Ok(value) => match decode_body(value) {
                    Ok(Some(next)) => body = next,
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(plugin = adapter.native.id(), %error, "invalid plugin translation response")
                    }
                },
                Err(error) => adapter.report_failure(&error),
            }
        }
        body
    }

    async fn translate(
        &self,
        input: TranslationInput<'_>,
        cancel: CancellationToken,
        method: &'static str,
        response: bool,
    ) -> Option<Bytes> {
        for adapter in self.active.iter() {
            if !adapter.is_active()
                || adapter.native.id() == self.skip_origin.as_ref()
                || adapter
                    .registration
                    .capabilities
                    .get(if response {
                        "response_translator"
                    } else {
                        "request_translator"
                    })
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                continue;
            }
            match adapter
                .invoke(
                    cancel.clone(),
                    method,
                    transform_request(&input, &input.body, response),
                )
                .await
            {
                Ok(value) => match decode_body(value) {
                    Ok(Some(body)) => return Some(body),
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(plugin = adapter.native.id(), %error, "invalid plugin translation response")
                    }
                },
                Err(error) => adapter.report_failure(&error),
            }
        }
        None
    }
}

fn transform_request(input: &TranslationInput<'_>, body: &[u8], response: bool) -> Value {
    if response {
        json!({
            "FromFormat": input.from,
            "ToFormat": input.to,
            "Model": input.model,
            "Stream": input.stream,
            "OriginalRequest": STANDARD.encode(input.original_request),
            "TranslatedRequest": STANDARD.encode(input.request),
            "Body": STANDARD.encode(body),
        })
    } else {
        json!({
            "FromFormat": input.from,
            "ToFormat": input.to,
            "Model": input.model,
            "Stream": input.stream,
            "Body": STANDARD.encode(body),
        })
    }
}

#[derive(Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct PayloadResponse {
    body: String,
}
impl Default for PayloadResponse {
    fn default() -> Self {
        Self {
            body: String::new(),
        }
    }
}

fn decode_body(value: Value) -> Result<Option<Bytes>, String> {
    let response: PayloadResponse =
        serde_json::from_value(value).map_err(|error| error.to_string())?;
    let body = STANDARD
        .decode(response.body)
        .map_err(|error| error.to_string())?;
    Ok((!body.is_empty()).then(|| Bytes::from(body)))
}
