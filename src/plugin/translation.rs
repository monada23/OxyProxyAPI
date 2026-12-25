use super::adapters::PluginAdapter;
use base64::{
    Engine,
    alphabet::STANDARD as BASE64_ALPHABET,
    engine::general_purpose::{GeneralPurpose, PAD, STANDARD},
};
use bytes::Bytes;
use serde::{Deserialize, de::DeserializeOwned};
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
    pub(super) active: Arc<[Arc<PluginAdapter>]>,
    pub(super) skip_origin: Arc<str>,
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

    pub fn has_response_translator(&self) -> bool {
        self.active.iter().any(|adapter| {
            adapter.is_available()
                && adapter.native.id() != self.skip_origin.as_ref()
                && adapter
                    .registration
                    .capabilities
                    .get("response_translator")
                    .and_then(Value::as_bool)
                    == Some(true)
        })
    }

    pub fn has_response_hooks(&self) -> bool {
        self.active.iter().any(|adapter| {
            adapter.is_available()
                && adapter.native.id() != self.skip_origin.as_ref()
                && [
                    "response_before_translator",
                    "response_translator",
                    "response_after_translator",
                ]
                .iter()
                .any(|capability| {
                    adapter
                        .registration
                        .capabilities
                        .get(capability)
                        .and_then(Value::as_bool)
                        == Some(true)
                })
        })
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
        input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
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
        input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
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
        input: TranslationInput<'_>,
        cancel: CancellationToken,
    ) -> Bytes {
        self.normalize(input, cancel, "response.normalize_after", true)
            .await
    }

    async fn normalize(
        &self,
        mut input: TranslationInput<'_>,
        cancel: CancellationToken,
        method: &'static str,
        response: bool,
    ) -> Bytes {
        for adapter in self.active.iter() {
            if !adapter.is_available()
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
                .invoke(cancel.clone(), method, transform_request(&input, response))
                .await
            {
                Ok(value) => match decode_body(value) {
                    Ok(Some(next)) => input.body = next,
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(plugin = adapter.native.id(), %error, "invalid plugin translation response")
                    }
                },
                Err(error) => adapter.report_failure(&error),
            }
        }
        input.body
    }

    async fn translate(
        &self,
        input: TranslationInput<'_>,
        cancel: CancellationToken,
        method: &'static str,
        response: bool,
    ) -> Option<Bytes> {
        for adapter in self.active.iter() {
            if !adapter.is_available()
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
                .invoke(cancel.clone(), method, transform_request(&input, response))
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

fn transform_request(input: &TranslationInput<'_>, response: bool) -> Value {
    let encode = |raw: &[u8]| (!raw.is_empty()).then(|| STANDARD.encode(raw));
    let mut request = json!({
        "FromFormat": input.from,
        "ToFormat": input.to,
        "Model": input.model,
        "Stream": input.stream,
        "Body": encode(&input.body),
    });
    if response {
        request["OriginalRequest"] = json!(encode(input.original_request));
        request["TranslatedRequest"] = json!(encode(input.request));
    }
    request
}

pub(super) fn decode_body(value: Value) -> Result<Option<Bytes>, String> {
    let fields = match value {
        Value::Object(fields) => fields,
        Value::Null => return Ok(None),
        _ => return Err("plugin payload response must be an object".into()),
    };
    let Some((_, field)) = fields
        .into_iter()
        .rev()
        .find(|(key, _)| key.eq_ignore_ascii_case("Body"))
    else {
        return Ok(None);
    };
    decode_bytes(field)
}

pub(super) fn deserialize_bytes<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Bytes>, D::Error> {
    decode_bytes(Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

fn decode_bytes(field: Value) -> Result<Option<Bytes>, String> {
    let body = match field {
        Value::Null => return Ok(None),
        Value::String(encoded) => {
            const GO_BASE64: GeneralPurpose =
                GeneralPurpose::new(&BASE64_ALPHABET, PAD.with_decode_allow_trailing_bits(true));
            let encoded = if encoded.contains(['\r', '\n']) {
                std::borrow::Cow::Owned(encoded.replace(['\r', '\n'], ""))
            } else {
                std::borrow::Cow::Borrowed(encoded.as_str())
            };
            GO_BASE64
                .decode(encoded.as_bytes())
                .map_err(|error| error.to_string())?
        }
        Value::Array(bytes) => bytes
            .into_iter()
            .map(|byte| {
                if byte.is_null() {
                    return Ok(0);
                }
                byte.as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or_else(|| "plugin payload response contains an invalid byte".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err("plugin payload response body must contain bytes".into()),
    };
    Ok((!body.is_empty()).then(|| Bytes::from(body)))
}

pub(super) fn decode_wire_response<T: DeserializeOwned>(
    value: Value,
) -> Result<T, super::PluginError> {
    // Go's JSON decoder matches struct fields case-insensitively and accepts null structs.
    let value = match value {
        Value::Null => json!({}),
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(mut name, value)| {
                    name.make_ascii_lowercase();
                    (name, value)
                })
                .collect(),
        ),
        value => value,
    };
    Ok(serde_json::from_value(value)?)
}
