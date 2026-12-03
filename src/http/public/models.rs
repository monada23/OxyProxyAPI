use http::StatusCode;
use serde_json::{Value, json};
use std::borrow::Cow;
const CLAUDE_DD_PREFIX: &str = "claude-fable-5-dd-";

pub fn resolve_claude_model(id: &str) -> Cow<'_, str> {
    let (base, suffix) = match id.rfind('(').filter(|_| id.ends_with(')')) {
        Some(index) => (&id[..index], &id[index..]),
        None => (id, ""),
    };
    match base
        .strip_prefix(CLAUDE_DD_PREFIX)
        .filter(|s| !s.is_empty())
    {
        Some(encoded) => Cow::Owned(encoded.chars().rev().chain(suffix.chars()).collect()),
        None => Cow::Borrowed(id),
    }
}

pub fn claude_catalog(mut models: Vec<Value>, disable_cloaking: bool) -> Value {
    if !disable_cloaking {
        for model in &mut models {
            if let Some(id) = model
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && !s.starts_with("claude-"))
            {
                model["id"] = Value::from(format!(
                    "{CLAUDE_DD_PREFIX}{}",
                    id.chars().rev().collect::<String>()
                ));
            }
        }
    }
    models.sort_by(|a, b| {
        a.get("display_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .cmp(b.get("display_name").and_then(Value::as_str).unwrap_or(""))
            .then_with(|| {
                a.get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .cmp(b.get("id").and_then(Value::as_str).unwrap_or(""))
            })
    });
    let first = models
        .first()
        .and_then(|m| m.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let last = models
        .last()
        .and_then(|m| m.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    json!({"data":models,"has_more":false,"first_id":first,"last_id":last})
}

pub fn gemini_catalog(mut models: Vec<Value>) -> Value {
    for model in &mut models {
        if let Some(name) = model
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        {
            if !name.starts_with("models/") {
                model["name"] = Value::from(format!("models/{name}"));
            }
            for key in ["displayName", "description"] {
                if model
                    .get(key)
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.is_empty())
                {
                    model[key] = Value::from(name.as_str());
                }
            }
        }
        if model.get("supportedGenerationMethods").is_none() {
            model["supportedGenerationMethods"] = json!(["generateContent"]);
        }
    }
    json!({"models":models})
}

pub fn select_model_detail(catalog: &Value, id: &str) -> Result<Value, (StatusCode, Value)> {
    if !catalog.is_object() {
        return Err((
            StatusCode::BAD_GATEWAY,
            json!({"error":{"message":"Invalid model catalog","type":"api_error"}}),
        ));
    }
    for field in ["data", "models"] {
        if let Some(items) = catalog.get(field).and_then(Value::as_array) {
            if let Some(item) = items.iter().find(|m| {
                m.get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .or_else(|| m.get("slug").and_then(Value::as_str))
                    == Some(id)
            }) {
                return Ok(item.clone());
            }
        }
    }
    Err((
        StatusCode::NOT_FOUND,
        json!({"error":{"message":"Model not found","type":"invalid_request_error","code":"model_not_found"}}),
    ))
}
