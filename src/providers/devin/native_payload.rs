use super::wire;
use crate::{
    core::{CredentialSnapshot, ExecutionError, ExecutionRequest},
    registry::catalog::Catalogs,
    translate::common::payload::{self, PayloadInput},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::StatusCode;
use serde_json::{Value, json};

#[derive(Clone, Copy)]
struct Field {
    number: u64,
    name: &'static str,
    kind: u8,
    repeated: bool,
    children: &'static [Field],
    binary: bool,
    json: bool,
}
const fn field(number: u64, name: &'static str, kind: u8) -> Field {
    Field {
        number,
        name,
        kind,
        repeated: false,
        children: &[],
        binary: false,
        json: false,
    }
}
const CALL: &[Field] = &[
    field(1, "id", 2),
    field(2, "name", 2),
    field(3, "arguments", 2),
];
const IMAGE: &[Field] = &[field(1, "data", 2), field(2, "mime_type", 2)];
const PROMPT: &[Field] = &[
    field(1, "id", 2),
    field(2, "source", 0),
    field(3, "content", 2),
    Field {
        repeated: true,
        children: CALL,
        ..field(6, "tool_calls", 2)
    },
    field(7, "tool_call_id", 2),
    Field {
        repeated: true,
        children: IMAGE,
        ..field(10, "images", 2)
    },
    field(11, "thinking", 2),
    Field {
        binary: true,
        ..field(12, "signature", 2)
    },
    field(18, "signature_type", 2),
];
const COMPLETION: &[Field] = &[
    field(1, "enabled", 0),
    field(2, "max_tokens", 0),
    field(3, "parameter_3", 0),
    field(5, "temperature", 1),
    field(7, "top_k", 0),
    field(8, "top_p", 1),
];
const TOOL: &[Field] = &[
    field(1, "name", 2),
    field(2, "description", 2),
    Field {
        json: true,
        ..field(3, "parameters", 2)
    },
];
const ROOT: &[Field] = &[
    field(2, "system_prompt", 2),
    Field {
        repeated: true,
        children: PROMPT,
        ..field(3, "prompts", 2)
    },
    Field {
        children: COMPLETION,
        ..field(8, "completion_config", 2)
    },
    Field {
        repeated: true,
        children: TOOL,
        ..field(10, "tools", 2)
    },
    field(16, "cascade_id", 2),
    field(21, "model", 2),
];
fn decode(bytes: &[u8], fields: &[Field]) -> Result<Value, String> {
    let mut out = json!({});
    let mut pos = 0;
    while pos < bytes.len() {
        let (number, kind, bytes) = wire::next_field(bytes, &mut pos)?;
        let Some(field) = fields.iter().find(|f| f.number == number) else {
            continue;
        };
        let value = match kind {
            0 => json!(wire::as_varint(bytes)),
            1 => json!(f64::from_le_bytes(
                bytes.try_into().map_err(|_| "invalid fixed64")?
            )),
            2 if !field.children.is_empty() => decode(bytes, field.children)?,
            2 if field.binary => json!(STANDARD.encode(bytes)),
            2 if field.json => serde_json::from_slice(bytes)
                .unwrap_or_else(|_| json!(String::from_utf8_lossy(bytes))),
            2 => json!(String::from_utf8_lossy(bytes)),
            _ => Value::Null,
        };
        if field.repeated {
            if !out[field.name].is_array() {
                out[field.name] = json!([]);
            }
            out[field.name].as_array_mut().unwrap().push(value);
        } else {
            out[field.name] = value;
        }
    }
    Ok(out)
}
fn encode(original: &[u8], body: &Value, fields: &[Field]) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(original.len());
    let mut pos = 0;
    while pos < original.len() {
        let start = pos;
        let (number, _, _) = wire::next_field(original, &mut pos)?;
        if !fields.iter().any(|f| f.number == number) {
            out.extend_from_slice(&original[start..pos]);
        }
    }
    for field in fields {
        let Some(value) = body.get(field.name).filter(|v| !v.is_null()) else {
            continue;
        };
        let values = if field.repeated {
            value.as_array().map(Vec::as_slice).unwrap_or(&[])
        } else {
            std::slice::from_ref(value)
        };
        for value in values {
            match field.kind {
                0 => wire::put_varint(
                    field.number,
                    value
                        .as_u64()
                        .or_else(|| value.as_str().and_then(|v| v.parse().ok()))
                        .unwrap_or(0),
                    &mut out,
                ),
                1 => wire::put_fixed64(
                    field.number,
                    value
                        .as_f64()
                        .or_else(|| value.as_str().and_then(|v| v.parse().ok()))
                        .unwrap_or(0.0)
                        .to_bits(),
                    &mut out,
                ),
                _ => {
                    let bytes = if !field.children.is_empty() {
                        encode(&[], value, field.children)?
                    } else if field.binary {
                        STANDARD
                            .decode(value.as_str().unwrap_or(""))
                            .map_err(|e| format!("Devin payload {}: {e}", field.name))?
                    } else if field.json {
                        value.to_string().into_bytes()
                    } else {
                        value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string())
                            .into_bytes()
                    };
                    wire::put_bytes(field.number, &bytes, &mut out);
                }
            }
        }
    }
    Ok(out)
}
pub(super) fn finalize(
    wire: &[u8],
    interactions: &Value,
    request: &ExecutionRequest,
    requested_model: &str,
    credential: &CredentialSnapshot,
    config: &Value,
    catalogs: &Catalogs,
) -> Result<(Vec<u8>, Value), ExecutionError> {
    let fail = |e| super::failure(StatusCode::BAD_REQUEST, e);
    let mut view = decode(wire, ROOT).map_err(fail)?;
    let before = view.clone();
    let mut original = json!({});
    for (target, sources) in [
        ("/model", &["/model"][..]),
        (
            "/system_prompt",
            &["/system_instruction", "/systemInstruction"],
        ),
        ("/prompts", &["/input"]),
        ("/tools", &["/tools"]),
        (
            "/cascade_id",
            &[
                "/session_id",
                "/sessionId",
                "/conversation_id",
                "/previous_interaction_id",
            ],
        ),
        (
            "/completion_config/max_tokens",
            &[
                "/generation_config/max_output_tokens",
                "/generationConfig/max_output_tokens",
            ],
        ),
        (
            "/completion_config/temperature",
            &[
                "/generation_config/temperature",
                "/generationConfig/temperature",
                "/temperature",
            ],
        ),
        (
            "/completion_config/top_k",
            &["/generation_config/top_k", "/generationConfig/top_k"],
        ),
        (
            "/completion_config/top_p",
            &["/generation_config/top_p", "/generationConfig/top_p"],
        ),
    ] {
        if let Some(value) = sources.iter().find_map(|p| interactions.pointer(p)) {
            let value = if matches!(target, "/prompts" | "/tools") {
                view.pointer(target).unwrap_or(value)
            } else {
                value
            };
            if let Some(name) = target.strip_prefix("/completion_config/") {
                if !original["completion_config"].is_object() {
                    original["completion_config"] = json!({});
                }
                original["completion_config"][name] = value.clone();
            } else {
                original[&target[1..]] = value.clone();
            }
        }
    }
    payload::apply(
        &mut view,
        PayloadInput {
            config,
            model: crate::translate::common::thinking::parse_suffix(&request.model).model,
            requested_model,
            source_model_ids: &[],
            protocol: "devin",
            source_protocol: &request.source_format,
            target_executor: "devin",
            root: "",
            original: Some(&original),
            request_path: &request.path,
            headers: &request.headers,
            credential: Some(credential),
            catalogs,
            tracked_paths: &[],
        },
    );
    let encoded = if view == before {
        wire.to_vec()
    } else {
        encode(wire, &view, ROOT).map_err(fail)?
    };
    Ok((encoded, view))
}
