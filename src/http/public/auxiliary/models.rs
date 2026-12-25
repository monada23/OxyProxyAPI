// CLIProxyAPI internal/client/musecode/models.go (MIT), conservative per-route capabilities.
use crate::{
    http::public::{request::PublicRequest, state::PublicState},
    registry::{ModelInfo, ThinkingSupport, catalog::Catalogs},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

struct Route {
    canonical: String,
    owner: String,
    kind: String,
    name: String,
    description: String,
    created: i64,
    input: Vec<String>,
    output: Vec<String>,
    context: i64,
    completion: i64,
    levels: Vec<String>,
}
fn text<'a>(value: &'a Value, keys: &[&str]) -> &'a str {
    keys.iter()
        .find_map(|key| {
            value
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
        })
        .unwrap_or("")
}
fn positive(value: &Value, keys: &[&str]) -> i64 {
    keys.iter()
        .find_map(|key| {
            value
                .get(*key)
                .and_then(|v| {
                    v.as_i64()
                        .or_else(|| v.as_str().and_then(|v| v.parse().ok()))
                })
                .filter(|v| *v > 0)
        })
        .unwrap_or(0)
}
fn modalities(value: &Value, key: &str) -> Vec<String> {
    let mut result = Vec::new();
    for value in value
        .get(key)
        .or_else(|| {
            value.get(match key {
                "supported_input_modalities" => "supportedInputModalities",
                "supported_output_modalities" => "supportedOutputModalities",
                _ => key,
            })
        })
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let value = value.trim().to_ascii_lowercase();
        if !value.is_empty() && !result.contains(&value) {
            result.push(value);
        }
    }
    result
}
fn owner(kind: &str, provider: &str, canonical: &str, id: &str) -> String {
    for value in [kind, provider] {
        let owner = match value {
            "meta" => "meta",
            "copilot" => "copilot",
            "devin" => "devin",
            "claude" | "antigravity" => "anthropic",
            "gemini" | "vertex" | "aistudio" | "gemini-cli" => "google",
            "xai" => "xai",
            "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com" => "moonshot",
            "codex" | "codex-free" | "codex-plus" | "codex-team" | "codex-pro" | "openai"
            | "openai-image" => "openai",
            _ => "",
        };
        if !owner.is_empty() {
            return owner.into();
        }
    }
    for name in [canonical, id] {
        let owner = if name.starts_with("muse-") || name.starts_with("agnes-") {
            "meta"
        } else if name.starts_with("copilot/") {
            "copilot"
        } else if name.starts_with("devin/") {
            "devin"
        } else if name.starts_with("claude-") {
            "anthropic"
        } else if name.starts_with("gemini-") || name.starts_with("imagen-") {
            "google"
        } else if name.starts_with("grok-") {
            "xai"
        } else if name.starts_with("kimi-") {
            "moonshot"
        } else if ["gpt-", "o1", "o3", "o4"]
            .iter()
            .any(|p| name.starts_with(p))
            || name.contains("codex")
        {
            "openai"
        } else {
            ""
        };
        if !owner.is_empty() {
            return owner.into();
        }
    }
    if !kind.is_empty() {
        kind.into()
    } else if !provider.is_empty() {
        provider.into()
    } else {
        "custom".into()
    }
}
fn output(id: &str, canonical: &str, kind: &str) -> Vec<String> {
    let name = if canonical.is_empty() { id } else { canonical };
    let modality = match kind {
        "openai-image" | "image" => "image",
        "video" => "video",
        "audio" | "tts" => "audio",
        _ if [
            "muse-image",
            "agnes-image",
            "gpt-image",
            "imagen-",
            "grok-imagine-image",
            "dall-e",
        ]
        .iter()
        .any(|p| name.starts_with(p)) =>
        {
            "image"
        }
        _ if name.starts_with("grok-imagine-video") => "video",
        _ if ["grok-tts", "grok-voice-tts", "tts-"]
            .iter()
            .any(|p| name.starts_with(p)) =>
        {
            "audio"
        }
        _ => "text",
    };
    vec![modality.into()]
}
fn levels(thinking: Option<ThinkingSupport>) -> Vec<String> {
    let Some(thinking) = thinking else {
        return Vec::new();
    };
    if !thinking.levels.is_empty() {
        let mut result = Vec::new();
        for level in thinking.levels {
            let level = level.trim().to_ascii_lowercase();
            if ["minimal", "low", "medium", "high", "xhigh", "max", "ultra"]
                .contains(&level.as_str())
                && !result.contains(&level)
            {
                result.push(level);
            }
        }
        return result;
    }
    if thinking.min <= 0 && thinking.max <= 0 {
        return Vec::new();
    }
    let mut choices = Vec::<(i64, i64, &str)>::new();
    for (level, budget) in [
        ("minimal", 512_i64),
        ("low", 1024),
        ("medium", 8192),
        ("high", 24576),
        ("xhigh", 32768),
        ("max", 128000),
    ] {
        let clamped = budget.max(thinking.min).min(if thinking.max > 0 {
            thinking.max
        } else {
            i64::MAX
        });
        let distance = (budget - clamped).abs();
        if let Some(choice) = choices.iter_mut().find(|choice| choice.0 == clamped) {
            if distance < choice.1 {
                *choice = (clamped, distance, level);
            }
        } else {
            choices.push((clamped, distance, level));
        }
    }
    choices
        .into_iter()
        .map(|(_, _, level)| level.to_owned())
        .collect()
}
fn resolve(id: &str, provider: &str, value: Value, catalogs: &Catalogs) -> Route {
    let canonical = text(&value, &["metadata_model_id"]).to_owned();
    let fallback = if canonical.is_empty() {
        catalogs.lookup(id)
    } else {
        catalogs.lookup(&canonical).or_else(|| {
            canonical
                .eq_ignore_ascii_case(id)
                .then(|| catalogs.lookup(id))
                .flatten()
        })
    };
    let fallback = fallback
        .and_then(|model| serde_json::to_value(model.as_ref()).ok())
        .unwrap_or(Value::Null);
    let first = |keys: &[&str]| {
        let own = text(&value, keys);
        if own.is_empty() {
            text(&fallback, keys).to_owned()
        } else {
            own.to_owned()
        }
    };
    let kind = first(&["type"]);
    let mut owned = first(&["owned_by"]);
    if owned.is_empty() {
        owned = owner(
            &kind.to_ascii_lowercase(),
            &provider.to_ascii_lowercase(),
            &canonical.to_ascii_lowercase(),
            &id.to_ascii_lowercase(),
        );
    }
    let created = value["created"]
        .as_i64()
        .filter(|n| *n > 0)
        .or_else(|| fallback["created"].as_i64())
        .unwrap_or(0);
    let mut input = modalities(&value, "supported_input_modalities");
    if input.is_empty() && value["explicit_input_modalities"] != true {
        input = modalities(&fallback, "supported_input_modalities");
    }
    if input.is_empty() {
        input.push("text".into());
    }
    let mut out = modalities(&value, "supported_output_modalities");
    let explicit = !out.is_empty() || value["has_output_modalities"] == true;
    if out.is_empty() {
        out = if explicit {
            vec!["text".into()]
        } else {
            modalities(&fallback, "supported_output_modalities")
        };
    }
    let explicit = explicit || !out.is_empty();
    if out.is_empty() {
        out = output(
            &id.to_ascii_lowercase(),
            &canonical.to_ascii_lowercase(),
            &kind.to_ascii_lowercase(),
        );
    }
    let hidden = !out.iter().any(|v| v == "text")
        || (!explicit
            && ["openai-image", "image", "video", "audio", "tts"].contains(&kind.as_str()));
    let context = positive(
        &value,
        &["max_context_length", "context_length", "inputTokenLimit"],
    );
    let completion = positive(&value, &["max_completion_tokens", "outputTokenLimit"]);
    let thinking = value
        .get("thinking")
        .filter(|v| !v.is_null())
        .cloned()
        .or_else(|| {
            (value["explicit_thinking"] != true)
                .then(|| fallback.get("thinking").cloned())
                .flatten()
        });
    Route {
        canonical,
        owner: owned,
        kind,
        name: first(&["display_name", "displayName"]),
        description: first(&["description"]),
        created,
        input,
        output: out,
        context: if context > 0 {
            context
        } else {
            positive(
                &fallback,
                &["max_context_length", "context_length", "inputTokenLimit"],
            )
        },
        completion: if completion > 0 {
            completion
        } else {
            positive(&fallback, &["max_completion_tokens", "outputTokenLimit"])
        },
        levels: if hidden {
            vec![]
        } else {
            levels(thinking.and_then(|v| serde_json::from_value(v).ok()))
        },
    }
}

pub(crate) fn catalog(
    state: &PublicState,
    request: &PublicRequest,
    models: &[Arc<ModelInfo>],
    home: bool,
) -> Value {
    let config = state
        .config
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    let mut unique = BTreeMap::new();
    for model in models {
        if !model.id.trim().is_empty() {
            unique.entry(model.id.trim()).or_insert(model);
        }
    }
    let available: BTreeSet<_> = unique.keys().copied().collect();
    let data: Vec<_> = unique.into_iter().map(|(id,model)| {
        let mut routes:Vec<_> = if home {
            model.metadata.get("_home_routes").and_then(Value::as_array).into_iter().flatten().filter_map(|route| {
                let mut value = route.get("model")?.clone();
                let provider = text(route, &["provider"]);
                let metadata_id = text(&value, &["metadata_model_id", "name"]);
                let model_name = text(&value, &["name"]);
                if let Some(context) = super::super::models::home_oauth_context(&config.value, provider, id, metadata_id, model_name) {
                    value["max_context_length"] = json!(context);
                }
                Some(resolve(id, provider, value, &state.catalogs))
            }).collect()
        } else {state.coordinator.catalog_routes(id,&request.scope).into_iter().map(|(provider,model)|resolve(id,&provider,serde_json::to_value(model.as_ref()).unwrap(),&state.catalogs)).collect()};
        if routes.is_empty() {routes.push(resolve(id,"",serde_json::to_value(model.as_ref()).unwrap(),&state.catalogs));}
        let canonical=&routes[0].canonical;
        let canonical=if routes.iter().all(|route|route.canonical.eq_ignore_ascii_case(canonical)){canonical.as_str()}else{""};
        let owned=routes.iter().map(|r|r.owner.as_str()).find(|s|!s.is_empty()).unwrap_or(&model.owned_by);
        let kind=routes.iter().map(|r|r.kind.as_str()).find(|s|!s.is_empty()).unwrap_or(&model.kind);
        let name=routes.iter().map(|r|r.name.as_str()).find(|s|!s.is_empty()).or_else(||model.metadata.get("display_name").and_then(Value::as_str)).unwrap_or(id);
        let description=routes.iter().map(|r|r.description.as_str()).find(|s|!s.is_empty()).or_else(||model.metadata.get("description").and_then(Value::as_str));
        let created=routes.iter().map(|r|r.created).find(|n|*n>0).unwrap_or(model.created);
        let mut input=routes[0].input.clone(); let mut out=routes[0].output.clone(); let mut reasoning=routes[0].levels.clone();
        for route in &routes[1..] {input.retain(|v|route.input.contains(v));out.retain(|v|route.output.contains(v));reasoning.retain(|v|route.levels.contains(v));}
        if input.is_empty() {input.push("text".into());}
        let hidden=if out.is_empty() {out=routes.iter().find(|r|!r.output.iter().any(|v|v=="text")&&!r.output.is_empty()).map(|r|r.output.clone()).unwrap_or_else(||vec!["image".into()]);true}else{!out.iter().any(|v|v=="text")};
        if hidden {reasoning.clear();}
        let meta=owned=="meta"||kind=="meta"||if !canonical.is_empty(){canonical.starts_with("muse-")||canonical.starts_with("agnes-")}else{id.starts_with("muse-")||id.starts_with("agnes-")};
        let family=if meta {if hidden && (canonical.starts_with("muse-image")||id.starts_with("muse-image")){"muse-image"}else if hidden&&(canonical.starts_with("agnes-image")||id.starts_with("agnes-image")){"agnes-image"}else{"avocado"}}else if !owned.is_empty()&&owned!="custom"{owned}else if !kind.is_empty(){kind}else if !owned.is_empty(){owned}else{"openai"};
        let mut options=json!({});let mut variants=json!({});
        if !reasoning.is_empty(){
            let preference=if family=="avocado"{["high","medium"]}else{["medium","high"]};
            let default=preference.into_iter().find(|p|reasoning.iter().any(|level|level==p)).unwrap_or(&reasoning[0]);
            options=json!({"reasoningEffort":default,"forceReasoning":true,"include":["reasoning.encrypted_content"]});
            if family=="avocado"{options["temperature"]=json!(0.9);options["top_p"]=json!(0.9);}
            for level in &reasoning{variants[level]=json!({"reasoningEffort":level});}
        }
        let release=chrono::DateTime::from_timestamp(created,0).filter(|_|created>0).map(|time|time.format("%Y-%m-%d").to_string()).unwrap_or_default();
        let mut metadata=json!({"name":name,"family":family,"release_date":release,"is_hidden":hidden,"attachment":input.iter().any(|v|v!="text"),"reasoning":!reasoning.is_empty(),"temperature":reasoning.is_empty()&&!hidden,"tool_call":!hidden,"modalities":{"input":input,"output":out},"options":options,"description":description});
        let context=routes.iter().map(|r|r.context).filter(|n|*n>0).min().unwrap_or(0);let completion=routes.iter().map(|r|r.completion).filter(|n|*n>0).min().unwrap_or(0);
        if context>0||completion>0{let mut limits=json!({});if context>0{limits["context"]=json!(context);}if completion>0{limits["output"]=json!(completion);}metadata["limit"]=limits;}
        if !reasoning.is_empty(){metadata["variants"]=variants;}
        if id.to_ascii_lowercase().starts_with("muse-wonder-")&&available.contains("muse-spark-1.3"){metadata["background_agent_model"]=json!("muse-spark-1.3");}
        json!({"id":id,"object":"model","created":created,"owned_by":owned,"metadata":{"muse-code":metadata}})
    }).collect();
    json!({"object":"list","data":data})
}
