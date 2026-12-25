use serde_json::{Value, json};
use std::fmt::Write;

const HEADING: &str = "Available model overrides (optional; inherited parent model is preferred):";

pub(super) async fn markdown(
    state: &crate::http::public::state::PublicState,
    public: &crate::http::public::request::PublicRequest,
    templates: &[Value],
    cancel: &tokio_util::sync::CancellationToken,
) -> String {
    let Some(default) = templates
        .iter()
        .find(|m| {
            m["slug"]
                .as_str()
                .is_some_and(|slug| slug.trim() == "gpt-5.5")
        })
        .or_else(|| {
            templates.iter().find(|m| {
                m["slug"]
                    .as_str()
                    .is_some_and(|slug| !slug.trim().is_empty())
            })
        })
    else {
        return String::new();
    };
    let models = if let Some(client) = &public.home {
        let headers = public
            .inbound_headers()
            .keys()
            .map(|name| {
                (
                    name.as_str().to_owned(),
                    public
                        .inbound_headers()
                        .get_all(name)
                        .iter()
                        .filter_map(|v| v.to_str().ok().map(str::trim))
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            })
            .collect();
        let query =
            std::collections::BTreeMap::from([("client_version".to_owned(), String::new())]);
        let Ok(raw) = client.get_models(headers, query, cancel).await else {
            return String::new();
        };
        let Ok(value) = serde_json::from_slice::<Value>(&raw) else {
            return String::new();
        };
        let Ok(models) = super::super::models::home_models(&value) else {
            return String::new();
        };
        models
    } else {
        state
            .coordinator
            .registry
            .available(&public.scope, std::time::Instant::now())
    };
    let mut profiles = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for model in &models {
        let id = model.id.trim();
        if id.is_empty() || !seen.insert(id) {
            continue;
        }
        let template = templates
            .iter()
            .find(|m| m["slug"].as_str().is_some_and(|slug| slug.trim() == id));
        let mut profile = template.unwrap_or(default).clone();
        if template.is_none() {
            let info = models.iter().find(|candidate| candidate.id.as_ref() == id);
            let info = public.home.is_none().then_some(info).flatten();
            let catalog_info = state.catalogs.lookup(id);
            let description = info
                .and_then(|m| m.metadata.get("description"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    catalog_info
                        .as_ref()
                        .and_then(|m| m.metadata.get("description"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                })
                .or_else(|| {
                    model
                        .metadata
                        .get(if public.home.is_some() {
                            "display_name"
                        } else {
                            "description"
                        })
                        .and_then(Value::as_str)
                })
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(id);
            profile["description"] = json!(description.trim());
            profile["display_name"] = model
                .metadata
                .get("display_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| json!(s))
                .unwrap_or_else(|| json!(id));
            profile["service_tiers"] = json!([]);
            if let Some(thinking) = model
                .thinking
                .as_ref()
                .or_else(|| catalog_info.as_ref().and_then(|m| m.thinking.as_ref()))
                .filter(|t| !t.levels.is_empty())
            {
                let levels: Vec<_> = thinking
                    .levels
                    .iter()
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| {
                        matches!(
                            s.as_str(),
                            "none" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra"
                        )
                    })
                    .collect();
                if !levels.is_empty() {
                    let default = levels
                        .iter()
                        .find(|s| s.as_str() == "medium")
                        .or_else(|| levels.iter().find(|s| s.as_str() != "none"))
                        .unwrap_or(&levels[0]);
                    profile["default_reasoning_level"] = json!(default);
                    profile["supported_reasoning_levels"] = json!(
                        levels
                            .iter()
                            .map(|s| json!({"effort":s}))
                            .collect::<Vec<_>>()
                    );
                }
            }
        }
        profiles.push((template.is_none(), id, profile));
    }
    profiles.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| {
                if a.0 {
                    a.2["display_name"]
                        .as_str()
                        .unwrap_or("")
                        .to_lowercase()
                        .cmp(&b.2["display_name"].as_str().unwrap_or("").to_lowercase())
                } else {
                    a.2["priority"]
                        .as_i64()
                        .or_else(|| {
                            a.2["priority"]
                                .as_f64()
                                .filter(|n| n.fract() == 0.0)
                                .map(|n| n as i64)
                        })
                        .unwrap_or(0)
                        .cmp(
                            &b.2["priority"]
                                .as_i64()
                                .or_else(|| {
                                    b.2["priority"]
                                        .as_f64()
                                        .filter(|n| n.fract() == 0.0)
                                        .map(|n| n as i64)
                                })
                                .unwrap_or(0),
                        )
                }
            })
            .then(a.1.cmp(b.1))
    });
    let mut output = String::new();
    for (_, id, profile) in profiles {
        let id = id.split_whitespace().collect::<Vec<_>>().join(" ");
        if id.contains('`') {
            let _ = write!(output, "- `` {id} ``: ");
        } else {
            let _ = write!(output, "- `{id}`: ");
        }
        let description = profile["description"]
            .as_str()
            .unwrap_or("")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let mut details = false;
        if !description.is_empty() {
            output.push_str(&description);
            if !description.ends_with(['.', '!', '?']) {
                output.push('.');
            }
            details = true;
        }
        let efforts: Vec<_> = profile["supported_reasoning_levels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v["effort"].as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| {
                matches!(
                    s.as_str(),
                    "none" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra"
                )
            })
            .collect();
        if !efforts.is_empty() {
            if details {
                output.push(' ');
            }
            output.push_str("Reasoning efforts: ");
            let default = profile["default_reasoning_level"]
                .as_str()
                .map(str::trim)
                .map(str::to_ascii_lowercase)
                .filter(|s| efforts.contains(s))
                .unwrap_or_else(|| efforts[0].clone());
            for (i, effort) in efforts.iter().enumerate() {
                if i > 0 {
                    output.push_str(", ");
                }
                output.push_str(effort);
                if *effort == default {
                    output.push_str(" (default)");
                }
            }
            output.push('.');
            details = true;
        }
        let mut seen_tiers = std::collections::BTreeSet::new();
        let tiers: Vec<_> = profile["service_tiers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v["id"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter(|s| seen_tiers.insert(*s))
            .collect();
        if !tiers.is_empty() {
            if details {
                output.push(' ');
            }
            output.push_str("Service tiers: ");
            output.push_str(&tiers.join(", "));
            output.push('.');
        }
        output.push('\n');
    }
    output.pop();
    output
}

pub(super) fn replace(description: &str, models: &str) -> String {
    let mut cleaned = String::new();
    let mut indent = "";
    let mut skipping = false;
    for line in description.split_inclusive('\n') {
        if line.trim() == HEADING {
            if indent.is_empty() {
                indent = &line[..line.find(HEADING).unwrap()];
            }
            skipping = true;
            continue;
        }
        if skipping && line.trim().starts_with("- ") {
            continue;
        }
        skipping = false;
        cleaned.push_str(line);
    }
    let section = format!("{indent}{HEADING}\n{models}\n");
    if let Some(index) = cleaned.find("Spawns an agent") {
        let start = cleaned[..index].rfind('\n').map_or(0, |i| i + 1);
        cleaned.insert_str(start, &section);
    } else {
        if !cleaned.is_empty() && !cleaned.ends_with('\n') {
            cleaned.push_str("\n\n");
        }
        cleaned.push_str(section.trim_end_matches('\n'));
    }
    cleaned
}
