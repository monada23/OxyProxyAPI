use crate::{
    registry::{
        ModelInfo,
        catalog::{Catalogs, split_devin_model},
    },
    translate::common::thinking,
};

pub fn resolve_model(raw: &str, effort: &str, budget: i64, catalogs: &Catalogs) -> String {
    let clean = raw
        .trim()
        .strip_prefix("devin/")
        .or_else(|| {
            raw.get(..6)
                .filter(|p| p.eq_ignore_ascii_case("devin/"))
                .map(|_| &raw[6..])
        })
        .unwrap_or(raw.trim());
    if known_suffix(clean) {
        return clean.to_owned();
    }
    let (mut base, mut requested, mut token_budget) =
        (clean.to_owned(), effort.trim().to_ascii_lowercase(), budget);
    if let Some(open) = clean.rfind('(').filter(|_| clean.ends_with(')')) {
        requested = clean[open + 1..clean.len() - 1].trim().to_ascii_lowercase();
        base = clean[..open].trim().to_owned();
        if let Ok(n) = requested.parse::<i64>()
            && n >= -1
        {
            token_budget = n;
            requested = if n == 0 {
                "none".into()
            } else if n == -1 {
                "auto".into()
            } else {
                String::new()
            };
        }
    } else if let Some((name, suffix)) = clean.rsplit_once(':') {
        base = name.trim().to_owned();
        requested = suffix.trim().to_ascii_lowercase();
    }
    let lower = base.to_ascii_lowercase();
    let normalized = lower.replace('.', "-");
    let mut effort = normalize_effort(&requested, token_budget);
    if effort == "auto" {
        let catalog_model = if normalized == "gemini-3-flash" {
            "gemini-3-8-flash"
        } else {
            &normalized
        };
        let info = catalogs
            .lookup_devin(catalog_model)
            .or_else(|| catalogs.lookup_devin(&lower));
        let levels = info
            .as_ref()
            .and_then(|info| info.thinking.as_ref())
            .map(|t| t.levels.as_slice())
            .unwrap_or(&[]);
        effort = thinking::clamp_level("medium", levels).to_owned();
    }
    match normalized.as_str() {
        "claude-haiku-4-5" => return "MODEL_PRIVATE_11".into(),
        "gpt-4-1" => return "MODEL_CHAT_GPT_4_1_2025_04_14".into(),
        "claude-sonnet-4-5" => {
            return if !effort.is_empty() && effort != "none" {
                "MODEL_PRIVATE_3"
            } else {
                "MODEL_PRIVATE_2"
            }
            .into();
        }
        "gemini-3-flash" => {
            return catalog_uid("gemini-3-8-flash", &effort, token_budget, catalogs);
        }
        "model_gpt_5_2" => {
            return format!(
                "MODEL_GPT_5_2_{}",
                clamp(&effort, &["none", "low", "medium", "high", "xhigh"], "low")
                    .to_ascii_uppercase()
            );
        }
        "model_google_gemini_3_0_flash" => {
            return format!(
                "MODEL_GOOGLE_GEMINI_3_0_FLASH_{}",
                clamp(&effort, &["minimal", "low", "medium", "high"], "high").to_ascii_uppercase()
            );
        }
        "model_claude_4_5_opus" => {
            return if !effort.is_empty() && effort != "none" {
                "MODEL_CLAUDE_4_5_OPUS_THINKING"
            } else {
                "MODEL_CLAUDE_4_5_OPUS"
            }
            .into();
        }
        "swe-1-7" => {
            let info = catalogs.lookup_devin("swe-1-7");
            let levels = info
                .as_ref()
                .and_then(|m| m.thinking.as_ref())
                .map(|t| t.levels.as_slice())
                .unwrap_or(&[]);
            return if thinking::clamp_level(&effort, levels) == "medium" {
                "swe-1-7-medium"
            } else {
                "swe-1-7"
            }
            .into();
        }
        "swe-1-6" => {
            return if effort == "fast" {
                "swe-1-6-fast"
            } else {
                "swe-1-6"
            }
            .into();
        }
        "glm-5-2" => {
            return match effort.as_str() {
                "none" => "glm-5-2-none".into(),
                "max" => "glm-5-2-max".into(),
                _ => "glm-5-2".into(),
            };
        }
        "glm-5-2-1m" => {
            return match effort.as_str() {
                "none" => "glm-5-2-none-1m".into(),
                "max" => "glm-5-2-max-1m".into(),
                _ => "glm-5-2-1m".into(),
            };
        }
        "claude-opus-4-6" | "claude-sonnet-4-6" => {
            return if !effort.is_empty() && effort != "none" {
                format!("{normalized}-thinking")
            } else {
                normalized
            };
        }
        "claude-opus-4-6-1m" => {
            return if !effort.is_empty() && effort != "none" {
                "claude-opus-4-6-thinking-1m".into()
            } else {
                normalized
            };
        }
        "claude-sonnet-4-6-1m" => {
            return if !effort.is_empty() && effort != "none" {
                "claude-sonnet-4-6-thinking-1m".into()
            } else {
                normalized
            };
        }
        _ => {}
    }
    let (base, _) = split_devin_model(&normalized);
    let model = catalogs
        .lookup_devin(&base)
        .or_else(|| catalogs.lookup_devin(&normalized))
        .or_else(|| catalogs.lookup_devin(&lower));
    let info = model.as_deref();
    let levels = info
        .and_then(|m| m.thinking.as_ref())
        .map(|t| t.levels.as_slice())
        .unwrap_or(&[]);
    if normalized.ends_with("-lightning") {
        let stem = normalized.trim_end_matches("-lightning");
        if known_suffix(stem) {
            return normalized;
        }
        if levels.is_empty() {
            return normalized;
        }
        let def = default_effort(stem, levels);
        let chosen = clamp_effort(&effort, info, &def);
        return format!("{stem}-{chosen}-lightning");
    }
    if levels.is_empty() {
        return normalized;
    }
    let def = default_effort(&normalized, levels);
    if let Some(level) = effort.strip_suffix("-fast") {
        let level = clamp_effort(level, info, &def);
        return format!("{normalized}-{level}-fast");
    }
    let chosen = clamp_effort(&effort, info, &def);
    if effort == "fast" {
        format!("{normalized}-{chosen}-fast")
    } else {
        format!("{normalized}-{chosen}")
    }
}
fn catalog_uid(model: &str, effort: &str, budget: i64, catalogs: &Catalogs) -> String {
    let eff = if effort.is_empty() && budget > 0 {
        thinking::budget_to_level(budget).unwrap_or("")
    } else {
        effort
    };
    let info = catalogs.lookup_devin(model);
    let levels = info
        .as_ref()
        .and_then(|m| m.thinking.as_ref())
        .map(|x| x.levels.as_slice())
        .unwrap_or(&[]);
    if levels.is_empty() {
        model.into()
    } else {
        format!("{}-{}", model, clamp(eff, levels, "high"))
    }
}
fn known_suffix(model: &str) -> bool {
    [
        "-none",
        "-low",
        "-medium",
        "-high",
        "-xhigh",
        "-max",
        "-fast",
        "-slow",
        "-priority",
        "-low-priority",
        "-medium-priority",
        "-high-priority",
        "-xhigh-priority",
        "-max-priority",
        "-low-fast",
        "-medium-fast",
        "-high-fast",
        "-xhigh-fast",
        "-max-fast",
        "-none-fast",
        "-thinking-1m",
        "-thinking",
        "-max-1m",
        "-none-1m",
        "-minimal-lightning",
        "-low-lightning",
        "-medium-lightning",
        "-high-lightning",
        "-xhigh-lightning",
        "-max-lightning",
        "-none-lightning",
        "_none",
        "_minimal",
        "_low",
        "_medium",
        "_high",
        "_xhigh",
        "_max",
        "_thinking",
    ]
    .iter()
    .any(|s| model.to_ascii_lowercase().ends_with(s))
}
fn normalize_effort(raw: &str, budget: i64) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "fast" => "fast".into(),
        "none" | "off" | "disabled" => "none".into(),
        "auto" | "adaptive" => "auto".into(),
        "" => {
            if budget == -1 {
                "auto".into()
            } else if budget > 0 {
                thinking::budget_to_level(budget).unwrap_or("").into()
            } else {
                String::new()
            }
        }
        v => v.into(),
    }
}
fn default_effort(model: &str, levels: &[String]) -> String {
    if model.contains("swe-2") && levels.iter().any(|l| l == "high") {
        return "high".into();
    }
    let has = |s: &str| levels.iter().any(|v| v == s);
    if has("none") && has("low") && model.starts_with("gpt-5") {
        return "low".into();
    }
    if has("high")
        && ["gemini", "grok", "glm", "deepseek", "kimi", "nemotron"]
            .iter()
            .any(|p| model.contains(p))
    {
        return "high".into();
    }
    ["medium", "high", "low"]
        .iter()
        .find(|x| has(x))
        .map(|x| (*x).into())
        .unwrap_or_else(|| levels.first().cloned().unwrap_or_default())
}
fn clamp_effort(requested: &str, model: Option<&ModelInfo>, default: &str) -> String {
    let Some(model) = model else {
        return if requested.is_empty() {
            default.into()
        } else {
            requested.into()
        };
    };
    let Some(thinking) = model.thinking.as_ref() else {
        return default.into();
    };
    let requested = if requested == "" { default } else { requested };
    let clamped = thinking::clamp_level(requested, &thinking.levels);
    thinking
        .levels
        .iter()
        .find(|v| v.eq_ignore_ascii_case(clamped))
        .cloned()
        .unwrap_or_else(|| default.into())
}
fn clamp<'a>(requested: &str, levels: &'a [impl AsRef<str>], default: &'a str) -> &'a str {
    levels
        .iter()
        .map(AsRef::as_ref)
        .find(|v| v.eq_ignore_ascii_case(requested))
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn known_suffixes_survive_and_effort_uses_catalog() {
        let c = Catalogs::embedded().unwrap();
        assert_eq!(
            resolve_model("devin/swe-2-flash-high", "", 0, &c),
            "swe-2-flash-high"
        );
        assert_eq!(
            resolve_model("swe-2-flash", "medium", 0, &c),
            "swe-2-flash-medium"
        );
        assert_eq!(resolve_model("swe-1-7(16000)", "", 0, &c), "swe-1-7-medium");
    }
    #[test]
    fn effort_clamp_accepts_catalog_strings_and_wire_literals() {
        let levels = [String::from("low"), String::from("HIGH")];
        assert_eq!(clamp("high", &levels, "low"), "HIGH");
        assert_eq!(clamp("invalid", &levels, "low"), "low");
        assert_eq!(clamp("", &["low", "high"], "high"), "high");
    }
}
