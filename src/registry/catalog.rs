use super::ModelInfo;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{Arc, RwLock},
};

pub type Models = Arc<[Arc<ModelInfo>]>;
type Sections = BTreeMap<String, Models>;
const SECTIONS: &[&str] = &[
    "claude",
    "gemini",
    "vertex",
    "aistudio",
    "codex-free",
    "codex-team",
    "codex-plus",
    "codex-pro",
    "copilot",
    "kimi",
    "antigravity",
    "xai",
    "meta",
];

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("invalid model catalog: {0}")]
    Invalid(String),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

struct Snapshot {
    general: Sections,
    published: Sections,
    devin: Models,
    devin_raw: Arc<[u8]>,
    devin_revision: u64,
    codex_raw: Arc<[u8]>,
    codex_revision: u64,
    codex_models: Arc<[Value]>,
}

pub struct Catalogs {
    state: RwLock<Snapshot>,
    builtins: Sections,
}

impl Catalogs {
    pub fn embedded() -> Result<Self, CatalogError> {
        let builtins = parse_sections(include_bytes!("models/builtins.json"))?;
        let general = parse_sections(include_bytes!("models/models.json"))?;
        let published = with_builtins(&general, &builtins);
        let devin = upsert(
            parse_devin(include_bytes!("models/devin_models.json"))?,
            &builtins["devin"],
        );
        let codex_raw: Arc<[u8]> =
            Arc::from(include_bytes!("models/codex_client_models.json").as_slice());
        let codex_models = parse_codex(&codex_raw)?;
        Ok(Self {
            builtins,
            state: RwLock::new(Snapshot {
                general,
                published,
                devin,
                devin_raw: Arc::from(include_bytes!("models/devin_models.json").as_slice()),
                devin_revision: 1,
                codex_raw,
                codex_revision: 1,
                codex_models,
            }),
        })
    }

    pub fn models(&self, channel: &str) -> Models {
        let channel = channel.trim().to_lowercase();
        let channel = canonical_channel(&channel);
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        if channel == "devin" {
            return state.devin.clone();
        }
        state.published.get(channel).cloned().unwrap_or_default()
    }

    pub fn lookup_in(&self, id: &str, channel: &str) -> Option<Arc<ModelInfo>> {
        let id = id.trim();
        if id.is_empty() {
            return None;
        }
        let channel = channel.trim().to_lowercase();
        let models = self.models(&channel);
        if let Some(model) = models.iter().find(|m| m.id.as_ref() == id) {
            return Some(model.clone());
        }
        if let Some((prefix, native)) = id
            .split_once('/')
            .filter(|(prefix, native)| prefix.eq_ignore_ascii_case(&channel) && !native.is_empty())
        {
            let _ = prefix;
            let lower = native.to_lowercase();
            if let Some(model) = models
                .iter()
                .find(|m| m.id.as_ref() == native)
                .or_else(|| models.iter().find(|m| m.id.as_ref() == lower))
            {
                let mut model = (**model).clone();
                model.id = format!("{channel}/{}", model.id).into();
                return Some(Arc::new(model));
            }
        }
        if channel == "claude" && id.starts_with("claude-") {
            let base = if id.ends_with(']') {
                id.find('[').filter(|i| *i > 0).map_or(id, |i| &id[..i])
            } else {
                id
            };
            if base != id {
                if let Some(model) = models.iter().find(|m| m.id.as_ref() == base) {
                    return Some(model.clone());
                }
            }
            let bytes = base.as_bytes();
            if bytes.len() > 9
                && bytes[bytes.len() - 9] == b'-'
                && bytes[bytes.len() - 8..].iter().all(u8::is_ascii_digit)
            {
                let family = &base[..base.len() - 9];
                return models.iter().find(|m| m.id.as_ref() == family).cloned();
            }
        }
        None
    }

    pub fn lookup(&self, id: &str) -> Option<Arc<ModelInfo>> {
        let id = id.trim();
        if let Some((channel, _)) = id.split_once('/') {
            if let Some(model) = self.lookup_in(id, channel) {
                return Some(model);
            }
        }
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        for section in [
            "claude",
            "gemini",
            "vertex",
            "aistudio",
            "codex-pro",
            "kimi",
            "antigravity",
            "xai",
            "meta",
            "copilot",
            "devin",
        ] {
            let models = if section == "devin" {
                Some(&state.devin)
            } else {
                state.general.get(section)
            };
            if let Some(model) =
                models.and_then(|models| models.iter().find(|m| m.id.as_ref() == id))
            {
                return Some(model.clone());
            }
        }
        drop(state);
        if id.starts_with("claude-") {
            self.lookup_in(id, "claude")
        } else {
            None
        }
    }

    pub fn lookup_devin(&self, id: &str) -> Option<Arc<ModelInfo>> {
        let clean = id.trim().to_lowercase();
        let clean = clean.strip_prefix("devin/").unwrap_or(&clean);
        let models = self.models("devin");
        models
            .iter()
            .find(|m| m.id.as_ref() == clean)
            .cloned()
            .or_else(|| {
                let (base, _) = split_devin_model(clean);
                models.iter().find(|m| m.id.as_ref() == base).cloned()
            })
    }

    pub fn publish_general(&self, bytes: &[u8]) -> Result<Vec<String>, CatalogError> {
        let mut general = parse_sections(bytes)?;
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if general.get("meta").is_none_or(|models| models.is_empty()) {
            if let Some(meta) = state.general.get("meta") {
                general.insert("meta".into(), meta.clone());
            }
        }
        let mut changed = Vec::new();
        for (section, providers) in [
            ("claude", &["claude"][..]),
            ("gemini", &["gemini", "gemini-interactions"]),
            ("vertex", &["vertex"]),
            ("aistudio", &["aistudio"]),
            ("codex-free", &["codex"]),
            ("codex-team", &["codex"]),
            ("codex-plus", &["codex"]),
            ("codex-pro", &["codex"]),
            ("copilot", &["copilot"]),
            ("kimi", &["kimi", "kimi-ai", "kimi.ai", "kimi.com"]),
            ("antigravity", &["antigravity"]),
            ("xai", &["xai"]),
            ("devin", &["devin"]),
            ("meta", &["meta"]),
        ] {
            if state.general.get(section).map(AsRef::as_ref).unwrap_or(&[])
                != general.get(section).map(AsRef::as_ref).unwrap_or(&[])
            {
                for provider in providers {
                    if !changed.iter().any(|p| p == provider) {
                        changed.push((*provider).to_owned());
                    }
                }
            }
        }
        state.published = with_builtins(&general, &self.builtins);
        state.general = general;
        Ok(changed)
    }

    pub fn publish_devin(&self, bytes: &[u8]) -> Result<bool, CatalogError> {
        let models = upsert(parse_devin(bytes)?, &self.builtins["devin"]);
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if state.devin_raw.as_ref() == bytes {
            return Ok(false);
        }
        state.devin = models;
        state.devin_raw = Arc::from(bytes);
        state.devin_revision += 1;
        Ok(true)
    }

    pub fn publish_codex(&self, bytes: &[u8]) -> Result<bool, CatalogError> {
        let models = parse_codex(bytes)?;
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if state.codex_raw.as_ref() == bytes {
            return Ok(false);
        }
        state.codex_models = models;
        state.codex_raw = Arc::from(bytes);
        state.codex_revision += 1;
        Ok(true)
    }

    pub fn codex_snapshot(&self) -> (Arc<[u8]>, u64, Arc<[Value]>) {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        (
            state.codex_raw.clone(),
            state.codex_revision,
            state.codex_models.clone(),
        )
    }

    pub fn devin_snapshot(&self) -> (Arc<[u8]>, u64) {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        (state.devin_raw.clone(), state.devin_revision)
    }

    pub fn uses_responses_lite(&self, slug: &str) -> bool {
        let slug = slug.trim();
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        state.codex_models.iter().any(|m| {
            m["slug"]
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(slug))
                && m["use_responses_lite"] == true
        })
    }

    pub fn thinking_levels(&self, slug: &str) -> Vec<String> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        state
            .codex_models
            .iter()
            .find(|m| {
                m["slug"]
                    .as_str()
                    .is_some_and(|id| id.eq_ignore_ascii_case(slug.trim()))
            })
            .and_then(|m| m["supported_reasoning_levels"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|level| level["effort"].as_str().map(|s| s.trim().to_owned()))
            .collect()
    }
}

fn canonical_channel(channel: &str) -> &str {
    match channel {
        "gemini-interactions" => "gemini",
        "codex" => "codex-pro",
        "kimi-ai" | "kimi.ai" | "kimi.com" => "kimi",
        "x-ai" | "grok" => "xai",
        "muse" => "meta",
        other => other,
    }
}

fn parse_sections(bytes: &[u8]) -> Result<Sections, CatalogError> {
    let input: Option<BTreeMap<String, Option<Vec<ModelInfo>>>> = serde_json::from_slice(bytes)?;
    let mut sections = BTreeMap::new();
    for (name, models) in input.unwrap_or_default() {
        let models = models.unwrap_or_default();
        if SECTIONS.contains(&name.as_str()) {
            let mut seen = HashSet::with_capacity(models.len());
            for model in &models {
                if model.id.trim().is_empty() || !seen.insert(model.id.trim()) {
                    return Err(CatalogError::Invalid(format!(
                        "{name} has empty or duplicate model ID"
                    )));
                }
            }
        }
        sections.insert(name, models.into_iter().map(Arc::new).collect());
    }
    Ok(sections)
}

fn with_builtins(general: &Sections, builtins: &Sections) -> Sections {
    let mut result = general.clone();
    for section in ["codex-free", "codex-team", "codex-plus", "codex-pro", "xai"] {
        let builtin = if section.starts_with("codex-") {
            "codex"
        } else {
            section
        };
        result.insert(
            section.into(),
            upsert(
                general.get(section).cloned().unwrap_or_default(),
                &builtins[builtin],
            ),
        );
    }
    result
}

fn upsert(models: Models, extras: &Models) -> Models {
    models
        .iter()
        .filter(|m| {
            !m.id.trim().is_empty()
                && !extras
                    .iter()
                    .any(|extra| extra.id.eq_ignore_ascii_case(m.id.trim()))
        })
        .chain(extras.iter())
        .cloned()
        .collect()
}

const LEVELS: &[&str] = &[
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "fast", "priority",
];

pub fn split_devin_model(id: &str) -> (String, &str) {
    if id == "swe-1-6-slow" {
        return (id.into(), "");
    }
    if id == "swe-1-6-fast" {
        return ("swe-1-6".into(), "");
    }
    for effort in [
        "none", "minimal", "low", "medium", "high", "xhigh", "max", "thinking",
    ] {
        if id.len() > effort.len()
            && id.as_bytes()[id.len() - effort.len() - 1] == b'_'
            && id
                .get(id.len() - effort.len()..)
                .is_some_and(|tail| tail.eq_ignore_ascii_case(effort))
        {
            return (
                id[..id.len() - effort.len() - 1].into(),
                if effort == "thinking" { "high" } else { effort },
            );
        }
    }
    for tail in ["fast", "priority"] {
        for effort in ["low", "medium", "high", "xhigh", "max", "none"] {
            if let Some(base) = id
                .strip_suffix(tail)
                .and_then(|s| s.strip_suffix('-'))
                .and_then(|s| s.strip_suffix(effort))
                .and_then(|s| s.strip_suffix('-'))
            {
                return (base.into(), effort);
            }
        }
    }
    for (suffix, effort, readd) in [
        ("-thinking-1m", "", "-1m"),
        ("-thinking", "", ""),
        ("-max-1m", "max", "-1m"),
        ("-none-1m", "none", "-1m"),
    ] {
        if let Some(base) = id.strip_suffix(suffix) {
            return (format!("{base}{readd}"), effort);
        }
    }
    for effort in &LEVELS[..7] {
        if let Some(base) = id
            .strip_suffix("-lightning")
            .and_then(|s| s.strip_suffix(effort))
            .and_then(|s| s.strip_suffix('-'))
        {
            return (format!("{base}-lightning"), effort);
        }
    }
    for effort in &LEVELS[..7] {
        if let Some(base) = id.strip_suffix(effort).and_then(|s| s.strip_suffix('-')) {
            return (base.into(), effort);
        }
    }
    (id.into(), "")
}

fn clean_display(name: &str) -> &str {
    let mut name = name.trim();
    loop {
        let mut changed = false;
        for suffix in [
            " Low Fast",
            " Medium Fast",
            " High Fast",
            " XHigh Fast",
            " Max Fast",
            " Low Thinking Fast",
            " Medium Thinking Fast",
            " High Thinking Fast",
            " XHigh Thinking Fast",
            " Max Thinking Fast",
            " No Thinking Fast",
            " Low Thinking",
            " Medium Thinking",
            " High Thinking",
            " XHigh Thinking",
            " Max Thinking",
            " No Thinking",
            " Low",
            " Medium",
            " High",
            " XHigh",
            " Max",
            " None",
            " Minimal",
            " Thinking",
            " Fast",
            " Lightning",
        ] {
            if let Some(tail) = name.get(name.len().saturating_sub(suffix.len())..) {
                if tail.eq_ignore_ascii_case(suffix) {
                    name = name[..name.len() - suffix.len()].trim();
                    changed = true;
                    break;
                }
            }
        }
        if !changed {
            return name;
        }
    }
}

pub fn parse_devin(bytes: &[u8]) -> Result<Models, CatalogError> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Input {
        Envelope {
            #[serde(default)]
            devin: Option<Vec<ModelInfo>>,
            #[serde(default)]
            models: Option<Vec<ModelInfo>>,
        },
        Array(Vec<ModelInfo>),
    }
    let models = match serde_json::from_slice(bytes)? {
        Input::Envelope { devin, models } => devin
            .filter(|m| !m.is_empty())
            .or(models)
            .unwrap_or_default(),
        Input::Array(models) => models,
    };
    if models.is_empty() {
        return Err(CatalogError::Invalid("empty Devin catalog".into()));
    }
    let mut seen = HashSet::with_capacity(models.len());
    let mut order = Vec::new();
    let mut aggregated: BTreeMap<String, (ModelInfo, BTreeSet<String>)> = BTreeMap::new();
    for mut model in models {
        let clean = model.id.trim().to_lowercase();
        let clean = clean.strip_prefix("devin/").unwrap_or(&clean);
        if clean.is_empty() || !seen.insert(clean.to_owned()) {
            return Err(CatalogError::Invalid(
                "empty or duplicate Devin model ID".into(),
            ));
        }
        model.id = clean.into();
        let (mut base, effort) = split_devin_model(clean);
        if base.is_empty() {
            base = clean.into();
        }
        let (entry, levels) = aggregated.entry(base.clone()).or_insert_with(|| {
            order.push(base.clone());
            let mut first = model.clone();
            first.id = base.clone().into();
            if let Some(name) = first.metadata.get("display_name").and_then(Value::as_str) {
                let cleaned = clean_display(name);
                if !cleaned.is_empty() {
                    first
                        .metadata
                        .insert("display_name".into(), Value::from(cleaned));
                }
            }
            (first, BTreeSet::new())
        });
        if base == clean {
            if let Some(name) = model
                .metadata
                .get("display_name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                entry
                    .metadata
                    .insert("display_name".into(), Value::from(clean_display(name)));
            }
            if !model.owned_by.is_empty() {
                entry.owned_by = model.owned_by.clone();
            }
        }
        for field in [
            "context_length",
            "max_completion_tokens",
            "inputTokenLimit",
            "outputTokenLimit",
        ] {
            if let Some(value) = model.metadata.get(field).filter(|v| {
                v.as_i64().unwrap_or(0)
                    > entry
                        .metadata
                        .get(field)
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
            }) {
                entry.metadata.insert(field.into(), value.clone());
            }
        }
        for field in [
            "supportedInputModalities",
            "supportedOutputModalities",
            "supportedGenerationMethods",
        ] {
            if let Some(values) = model.metadata.get(field).and_then(Value::as_array) {
                let list = entry
                    .metadata
                    .entry(field.into())
                    .or_insert_with(|| json!([]));
                let list = list
                    .as_array_mut()
                    .ok_or_else(|| CatalogError::Invalid(format!("{field} must be an array")))?;
                for value in values {
                    if !list.contains(value) {
                        list.push(value.clone());
                    }
                }
            }
        }
        if let Some(thinking) = &model.thinking {
            for value in thinking
                .levels
                .iter()
                .filter(|v| !v.is_empty() && *v != "priority")
            {
                levels.insert(value.clone());
            }
        }
        if !effort.is_empty() && effort != "priority" {
            levels.insert(effort.into());
        }
    }
    let mut result = Vec::with_capacity(order.len());
    for id in order {
        let (mut model, levels) = aggregated.remove(&id).unwrap();
        if id.ends_with("-lightning") {
            let name = model
                .metadata
                .get("display_name")
                .and_then(Value::as_str)
                .unwrap_or("");
            if !name.to_lowercase().ends_with("lightning") {
                model.metadata.insert(
                    "display_name".into(),
                    Value::from(format!("{name} Lightning").trim()),
                );
            }
        }
        if !levels.is_empty() {
            let mut levels: Vec<_> = levels.into_iter().collect();
            levels.sort_by(|a, b| {
                LEVELS
                    .iter()
                    .position(|v| *v == a)
                    .unwrap_or(99)
                    .cmp(&LEVELS.iter().position(|v| *v == b).unwrap_or(99))
                    .then_with(|| a.cmp(b))
            });
            model.thinking = Some(super::ThinkingSupport {
                levels,
                ..Default::default()
            });
        }
        if model.kind.is_empty() {
            model.kind = "devin".into();
        }
        if model.object.is_empty() {
            model.object = "model".into();
        }
        for (field, default) in [
            ("supportedInputModalities", json!(["text"])),
            ("supportedOutputModalities", json!(["text"])),
            (
                "supportedGenerationMethods",
                json!(["generateContent", "countTokens"]),
            ),
        ] {
            if model
                .metadata
                .get(field)
                .and_then(Value::as_array)
                .is_none_or(|v| v.is_empty())
            {
                model.metadata.insert(field.into(), default);
            }
        }
        for (field, fallback) in [
            ("inputTokenLimit", "context_length"),
            ("outputTokenLimit", "max_completion_tokens"),
        ] {
            if model
                .metadata
                .get(field)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                == 0
            {
                if let Some(value) = model
                    .metadata
                    .get(fallback)
                    .filter(|v| v.as_i64().is_some_and(|n| n > 0))
                    .cloned()
                {
                    model.metadata.insert(field.into(), value);
                }
            }
        }
        result.push(Arc::new(model));
    }
    Ok(result.into())
}

fn parse_codex(bytes: &[u8]) -> Result<Arc<[Value]>, CatalogError> {
    #[derive(Deserialize)]
    struct Input {
        models: Vec<Value>,
    }
    let input: Input = serde_json::from_slice(bytes)?;
    if input.models.is_empty() {
        return Err(CatalogError::Invalid("empty Codex catalog".into()));
    }
    let mut seen = HashSet::new();
    for model in &input.models {
        for field in [
            "slug",
            "display_name",
            "description",
            "base_instructions",
            "minimal_client_version",
            "visibility",
            "default_reasoning_level",
        ] {
            if model
                .get(field)
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
            {
                return Err(CatalogError::Invalid(format!(
                    "{field} must be a non-empty string"
                )));
            }
        }
        let slug = model["slug"].as_str().unwrap().trim();
        if !seen.insert(slug) {
            return Err(CatalogError::Invalid(format!(
                "duplicate Codex slug {slug}"
            )));
        }
        for (field, minimum) in [
            ("context_window", 1),
            ("max_context_window", 1),
            ("priority", 0),
        ] {
            let number = model[field].as_i64().or_else(|| {
                model[field]
                    .as_f64()
                    .filter(|n| n.fract() == 0.0 && *n < i64::MAX as f64 && *n >= 0.0)
                    .map(|n| n as i64)
            });
            if number.is_none_or(|n| n < minimum) {
                return Err(CatalogError::Invalid(format!(
                    "{field} must be an integer >= {minimum}"
                )));
            }
        }
        if model["context_window"].as_f64() > model["max_context_window"].as_f64() {
            return Err(CatalogError::Invalid(
                "context_window exceeds max_context_window".into(),
            ));
        }
        let levels = model["supported_reasoning_levels"]
            .as_array()
            .filter(|l| !l.is_empty())
            .ok_or_else(|| CatalogError::Invalid("missing supported_reasoning_levels".into()))?;
        let mut seen_levels = HashSet::new();
        for level in levels {
            let effort = level["effort"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| CatalogError::Invalid("missing reasoning effort".into()))?;
            if !seen_levels.insert(effort) {
                return Err(CatalogError::Invalid("duplicate reasoning effort".into()));
            }
        }
        if !seen_levels.contains(model["default_reasoning_level"].as_str().unwrap().trim()) {
            return Err(CatalogError::Invalid(
                "default reasoning level is not supported".into(),
            ));
        }
    }
    Ok(input.models.into())
}
