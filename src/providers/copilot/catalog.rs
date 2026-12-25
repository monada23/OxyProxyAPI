// Copilot account directory and CLI compatibility, ported from CLIProxyAPI (MIT).
use super::failure;
use crate::{
    core::ExecutionError,
    registry::catalog::Catalogs,
    registry::{ModelInfo, ThinkingSupport},
};
use http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
};

pub const CHAT: &str = "/chat/completions";
pub const MESSAGES: &str = "/v1/messages";
pub const RESPONSES: &str = "/responses";
pub const DECISIONS: &str = "/v1/decisions";
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Compatibility {
    pub system_prompt: String,
    pub endpoint: String,
    pub adaptive_mode: String,
    pub max_non_streaming_output_tokens: i64,
    pub limit_efforts: bool,
    pub default_verbosity: String,
    pub default_tool_choice: String,
    pub disable_snippy: bool,
    pub default_effort: String,
    pub default_budget: i64,
    pub default_max_tokens: i64,
    pub anthropic_betas: Vec<String>,
}
static COMPAT: LazyLock<BTreeMap<String, Compatibility>> = LazyLock::new(|| {
    serde_json::from_slice(include_bytes!("compat.json"))
        .expect("embedded Copilot CLI compatibility")
});
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Route {
    pub endpoint: String,
    pub format: String,
    pub info: ModelInfo,
    pub defaults: Compatibility,
    pub default_effort: String,
    pub default_budget: i64,
    pub non_streaming_output: i64,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Catalog {
    pub models: Vec<Value>,
    pub expires_at: i64,
    #[serde(default)]
    pub tiers: Vec<String>,
    #[serde(default)]
    pub account_plan: String,
    #[serde(default)]
    pub auto_expires_at: i64,
    #[serde(default)]
    pub aliases: BTreeMap<String, Vec<String>>,
}
impl Catalog {
    pub fn parse(raw: &Value, now: i64) -> Result<Self, ExecutionError> {
        let models = raw
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "copilot: missing models array"))?;
        let mut unique = BTreeMap::new();
        let models = models
            .iter()
            .filter(|m| unique.insert(text(&m["id"]).to_owned(), ()).is_none())
            .cloned()
            .collect();
        Ok(Self {
            models,
            expires_at: now + 7200,
            tiers: Vec::new(),
            account_plan: String::new(),
            auto_expires_at: 0,
            aliases: BTreeMap::new(),
        })
    }
    pub fn active(&self, now: i64) -> bool {
        now < self.expires_at && now >= self.expires_at - 7200
    }
    pub fn has_tier(&self, tier: &str, now: i64) -> bool {
        self.active(now) && now < self.auto_expires_at && self.tiers.iter().any(|s| s == tier)
    }
    pub fn entry(&self, id: &str) -> Option<&Value> {
        self.models.iter().find(|m| m["id"] == id)
    }
    pub fn route(&self, id: &str, catalogs: &Catalogs, home: bool) -> Option<Route> {
        let entry = self.entry(id)?;
        let preset = catalogs.lookup_in(id, "copilot").or_else(|| {
            home.then(|| {
                Arc::new(ModelInfo {
                    id: Arc::from(id),
                    ..Default::default()
                })
            })
        })?;
        resolve(entry, (*preset).clone(), home)
    }
    pub fn fusion_route(&self, id: &str, catalogs: &Catalogs) -> Option<Route> {
        let mut entry = self.entry(id)?.clone();
        let plans = array(&entry["billing"]["restricted_to"]);
        if reserved(id)
            || (!plans.is_empty()
                && !self.account_plan.is_empty()
                && !plans.iter().any(|p| p == &self.account_plan))
        {
            return None;
        }
        if let Some(endpoints) = entry["supported_endpoints"].as_array_mut() {
            endpoints.retain(|e| e != DECISIONS);
        }
        let info = catalogs
            .lookup_in(id, "copilot")
            .map(|m| (*m).clone())
            .unwrap_or_else(|| ModelInfo {
                id: Arc::from(id),
                ..Default::default()
            });
        resolve(&entry, info, false)
    }
    pub fn auto_route(&self, selected: &Value, catalogs: &Catalogs) -> Option<Route> {
        let id = text(&selected["id"]);
        if id.is_empty()
            || id.trim() != id
            || reserved(id)
            || !array(&selected["supported_endpoints"])
                .iter()
                .any(|e| matches!(e.as_str(), Some(CHAT | MESSAGES | RESPONSES)))
        {
            return None;
        }
        let mut model = selected.clone();
        let eligible = self.entry(id).filter(|entry| {
            let plans = array(&entry["billing"]["restricted_to"]);
            !array(&entry["supported_endpoints"]).is_empty()
                && (plans.is_empty()
                    || self.account_plan.is_empty()
                    || plans.iter().any(|p| p == &self.account_plan))
        });
        let endpoint = if let Some(entry) = eligible {
            let e = array(&entry["supported_endpoints"]);
            if e.iter().any(|e| e == MESSAGES) {
                MESSAGES
            } else if e.iter().any(|e| e == RESPONSES) {
                RESPONSES
            } else {
                CHAT
            }
        } else {
            match id {
                "o3" | "o4-mini" => RESPONSES,
                "claude-sonnet-5" => MESSAGES,
                _ => CHAT,
            }
        };
        model["supported_endpoints"] = json!([endpoint]);
        model.as_object_mut()?.remove("model_picker_enabled");
        let info = catalogs
            .lookup_in(id, "copilot")
            .map(|m| (*m).clone())
            .unwrap_or_else(|| ModelInfo {
                id: Arc::from(id),
                ..Default::default()
            });
        resolve(&model, info, false)
    }
}
pub fn tier(id: &str) -> &str {
    match id {
        "copilot/fusion-standard" => "balance",
        "copilot/fusion-high" => "hydrafusion",
        "copilot/fusion-max" => "hydrafusion-max",
        _ => "",
    }
}
fn reserved(id: &str) -> bool {
    let id = id.strip_prefix("copilot/").unwrap_or(id);
    id == "auto" || !tier(&format!("copilot/{id}")).is_empty()
}
pub fn resolve(model: &Value, mut info: ModelInfo, cold: bool) -> Option<Route> {
    let id = text(&model["id"]);
    if id.is_empty() || reserved(id) || !matches!(text(&model["policy"]["state"]), "" | "enabled") {
        return None;
    }
    let mut profile = COMPAT.get(id).cloned().unwrap_or_default();
    let endpoints = model
        .get("supported_endpoints")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| {
            if profile.endpoint.is_empty() {
                Vec::new()
            } else {
                vec![json!(profile.endpoint)]
            }
        });
    let decisions = endpoints.iter().any(|e| e == DECISIONS)
        && matches!(
            text(&model["capabilities"]["type"]),
            "" | "chat" | "decisions"
        );
    if !decisions
        && (model["model_picker_enabled"] == false
            || !matches!(text(&model["capabilities"]["type"]), "" | "chat")
            || profile.endpoint == DECISIONS)
    {
        return None;
    }
    let endpoint = if decisions {
        DECISIONS
    } else {
        [profile.endpoint.as_str(), RESPONSES, MESSAGES, CHAT]
            .into_iter()
            .find(|e| {
                matches!(*e, CHAT | MESSAGES | RESPONSES) && endpoints.iter().any(|v| v == e)
            })?
    };
    let endpoint = endpoint.to_owned();
    let format = match endpoint.as_str() {
        CHAT => "openai",
        MESSAGES => "claude",
        RESPONSES => "openai-response",
        DECISIONS => "openai-decisions",
        _ => return None,
    }
    .to_owned();
    if !profile.endpoint.is_empty() && endpoint != profile.endpoint {
        profile = Compatibility::default();
        info.thinking = None;
    }
    info.kind = Arc::from("copilot");
    info.owned_by = Arc::from("copilot");
    info.object = Arc::from("model");
    if !text(&model["name"]).is_empty() {
        info.metadata
            .insert("display_name".into(), model["name"].clone());
    }
    let non_streaming_output;
    if cold {
        non_streaming_output = profile.max_non_streaming_output_tokens;
    } else {
        let limits = &model["capabilities"]["limits"];
        for (source, target) in [
            ("max_context_window_tokens", "context_length"),
            ("max_prompt_tokens", "input_token_limit"),
            ("max_output_tokens", "output_token_limit"),
            ("max_output_tokens", "max_completion_tokens"),
        ] {
            info.metadata
                .insert(target.into(), json!(limits[source].as_i64().unwrap_or(0)));
        }
        info.metadata.insert(
            "supported_input_modalities".into(),
            if model["capabilities"]["supports"]["vision"] == true {
                json!(["TEXT", "IMAGE"])
            } else {
                json!(["TEXT"])
            },
        );
        info.thinking = account_thinking(model, &endpoint, &profile, info.thinking.as_ref());
        non_streaming_output = limits["max_non_streaming_output_tokens"]
            .as_i64()
            .unwrap_or(0);
    }
    let mut effort = String::new();
    let mut budget = 0;
    if let Some(thinking) = &info.thinking {
        for value in [
            text(&model["default_reasoning_effort"]),
            profile.default_effort.as_str(),
        ] {
            if thinking.levels.iter().any(|e| e == value) {
                effort = value.to_owned();
                break;
            }
        }
        if thinking.levels.is_empty() && profile.default_budget > 0 && thinking.max > 0 {
            budget = profile.default_budget.max(thinking.min).min(thinking.max);
        }
    }
    Some(Route {
        endpoint,
        format,
        info,
        defaults: profile,
        default_effort: effort,
        default_budget: budget,
        non_streaming_output,
    })
}
fn account_thinking(
    model: &Value,
    endpoint: &str,
    p: &Compatibility,
    preset: Option<&ThinkingSupport>,
) -> Option<ThinkingSupport> {
    let s = &model["capabilities"]["supports"];
    let preset_levels = preset.map(|p| p.levels.clone()).unwrap_or_default();
    let mut efforts = match s.get("reasoning_effort") {
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::Bool(false)) => Vec::new(),
        Some(Value::Bool(true)) if preset_levels.is_empty() => {
            vec!["low".into(), "medium".into(), "high".into()]
        }
        _ => preset_levels.clone(),
    };
    if p.limit_efforts && s.get("reasoning_effort").is_some() {
        efforts.retain(|e| preset_levels.contains(e));
    }
    let adaptive = match &s["adaptive_thinking"] {
        Value::Bool(false) => "",
        Value::String(v) if v == "unsupported" => "",
        Value::Bool(true) if p.adaptive_mode.is_empty() => "optional",
        Value::String(v) if matches!(v.as_str(), "optional" | "required" | "adaptive_only") => v,
        _ => &p.adaptive_mode,
    };
    let mut min = s["min_thinking_budget"].as_i64().unwrap_or(0);
    let mut max = s["max_thinking_budget"].as_i64().unwrap_or(0);
    if endpoint == MESSAGES {
        if adaptive.is_empty() {
            efforts.clear();
        } else if efforts.is_empty()
            && s.get("reasoning_effort").is_none()
            && preset_levels.is_empty()
        {
            efforts = vec!["low".into(), "medium".into(), "high".into()];
        }
        if matches!(adaptive, "required" | "adaptive_only") {
            min = 0;
            max = 0;
        }
    }
    if s["thinking"] == false || (efforts.is_empty() && (endpoint != MESSAGES || max <= 0)) {
        return None;
    }
    let zero_allowed = (endpoint == MESSAGES && adaptive != "adaptive_only")
        || (endpoint != MESSAGES && efforts.iter().any(|e| e == "none"));
    Some(ThinkingSupport {
        min,
        max,
        levels: efforts,
        zero_allowed,
        ..Default::default()
    })
}
pub(crate) fn text(v: &Value) -> &str {
    v.as_str().unwrap_or_default()
}
pub(crate) fn array(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_cli_normalization_and_headers() {
        let fixture: Value = serde_json::from_slice(include_bytes!(
            "../../../tests/fixtures/compat/copilot/native.json"
        ))
        .unwrap();
        let catalogs = Catalogs::embedded().unwrap();
        for case in array(&fixture["cases"]) {
            let catalog = Catalog::parse(&json!({"data":[case["entry"]]}), 1700000000).unwrap();
            let route = catalog
                .route(text(&case["entry"]["id"]), &catalogs, false)
                .unwrap();
            assert_eq!(route.endpoint, case["endpoint"]);
            assert_eq!(route.format, case["format"]);
            let mut body = case["input"].clone();
            super::super::wire::normalize(
                &mut body,
                &route,
                text(&case["source"]),
                &case["input"],
                case["stream"].as_bool().unwrap(),
            );
            assert_eq!(body, case["output"], "{}", case["id"]);
            let turn = super::super::Turn {
                scope: uuid::Uuid::nil(),
                session: uuid::Uuid::nil(),
                interaction: uuid::Uuid::nil(),
                task: uuid::Uuid::nil(),
                history: uuid::Uuid::nil(),
            };
            let headers =
                super::super::wire::inference_headers(&route, &body, "user", &turn).unwrap();
            for (name, value) in case["headers"].as_object().unwrap() {
                assert_eq!(
                    headers.get(name).unwrap().to_str().unwrap(),
                    text(&value[0])
                );
            }
        }
    }
}
