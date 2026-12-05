// MIT: Devin media extraction and signature replay from the pinned executor.
use super::wire::{Image, Prompt};
use crate::translate::common::signature::{self, Provider};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::collections::BTreeMap;

fn string<'a>(value: &'a Value, paths: &[&str]) -> &'a str {
    paths
        .iter()
        .find_map(|p| {
            value
                .pointer(p)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("")
}
pub(super) fn image(part: &Value) -> Option<Image> {
    if !matches!(
        string(part, &["/type"]).to_ascii_lowercase().as_str(),
        "image" | "input_image" | "image_url"
    ) {
        return None;
    }
    let mut data = string(part, &["/data"]);
    let mut mime = string(part, &["/mime_type"]);
    if data.is_empty() {
        data = string(part, &["/source/data"]);
        if mime.is_empty() {
            mime = string(part, &["/source/media_type"]);
        }
    }
    if data.is_empty() {
        let url = string(
            part,
            &[
                "/image_url/url",
                "/image_url",
                "/url",
                "/uri",
                "/file_uri",
                "/fileUri",
            ],
        );
        if let Some(url) = url.strip_prefix("data:") {
            if let Some((header, payload)) = url.split_once(',') {
                data = payload;
                if mime.is_empty() {
                    mime = header.split(';').next().unwrap_or("").trim();
                }
            }
        }
    }
    if data.is_empty() {
        data = string(part, &["/inline_data/data"]);
        if mime.is_empty() {
            mime = string(part, &["/inline_data/mime_type"]);
        }
    }
    (!data.is_empty()).then(|| Image {
        data: data.into(),
        mime: if mime.is_empty() { "image/png" } else { mime }.into(),
    })
}
pub(super) fn image_headers(text: &mut String, images: &[Image]) {
    if images.is_empty() || text.contains("[Image ") {
        return;
    }
    let header = images
        .iter()
        .enumerate()
        .map(|(i, img)| {
            let ext = match img.mime.trim().to_ascii_lowercase().as_str() {
                "image/jpeg" | "image/jpg" => "jpg",
                "image/webp" => "webp",
                "image/gif" => "gif",
                _ => "png",
            };
            format!("[Image {}: pasted_image_{}.{ext}]", i + 1, i + 1)
        })
        .collect::<Vec<_>>()
        .join("\n");
    *text = if text.is_empty() {
        header
    } else {
        format!("{header}\n\n{text}")
    };
}
pub(super) fn step_content(step: &Value) -> (String, Vec<Image>, String) {
    let content = &step["content"];
    let mut texts = Vec::new();
    let mut images = Vec::new();
    let mut dropped = String::new();
    if let Some(text) = content.as_str() {
        texts.push(text);
    } else if let Some(parts) = content.as_array() {
        for part in parts {
            if let Some(img) = image(part) {
                images.push(img);
                continue;
            }
            if let Some(t) = part["text"].as_str().filter(|s| !s.is_empty()) {
                texts.push(t);
                continue;
            }
            let kind = string(part, &["/type"]).to_ascii_lowercase();
            if dropped.is_empty()
                && matches!(
                    kind.as_str(),
                    "image"
                        | "input_image"
                        | "image_url"
                        | "audio"
                        | "input_audio"
                        | "video"
                        | "document"
                        | "file"
                        | "input_file"
                )
            {
                dropped = kind;
            }
        }
    } else if let Some(t) = step["text"].as_str() {
        texts.push(t);
    }
    let mut text = texts.join("\n");
    image_headers(&mut text, &images);
    (text, images, dropped)
}
fn wrapper<'a>(value: &'a Value) -> Option<&'a Value> {
    let object = value.as_object()?;
    for key in ["content", "output", "result"] {
        if object.contains_key(key)
            && object.keys().all(|k| {
                k == key
                    || k == "cache_control"
                    || value["type"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case("tool_result"))
                        && ["type", "tool_use_id", "id", "is_error"].contains(&k.as_str())
            })
        {
            return object.get(key);
        }
    }
    None
}
fn pure_text(value: &Value) -> bool {
    value["type"]
        .as_str()
        .is_some_and(|v| v.eq_ignore_ascii_case("text"))
        && value.as_object().is_some_and(|o| {
            o.keys()
                .all(|k| ["type", "text", "cache_control"].contains(&k.as_str()))
        })
}
fn result_target(value: &Value) -> (String, Vec<Image>) {
    if let Some(text) = value.as_str() {
        return (text.into(), vec![]);
    }
    if let Some(img) = image(value) {
        return (String::new(), vec![img]);
    }
    if let Some(target) = wrapper(value) {
        return result_target(target);
    }
    if pure_text(value) {
        return (value["text"].as_str().unwrap_or("").into(), vec![]);
    }
    if let Some(items) = value.as_array() {
        let mut texts = Vec::new();
        let mut images = Vec::new();
        let mut structured = false;
        for item in items {
            if let Some(img) = image(item) {
                images.push(img);
                structured = true;
            } else if let Some(target) = wrapper(item) {
                structured = true;
                let (t, imgs) = result_target(target);
                if !t.is_empty() {
                    texts.push(t);
                }
                images.extend(imgs);
            } else if pure_text(item) {
                structured = true;
                let text = item["text"].as_str().unwrap_or("");
                if !text.is_empty() {
                    texts.push(text.into());
                }
            } else {
                texts.push(item.to_string());
            }
        }
        if structured || !images.is_empty() {
            return (texts.join("\n"), images);
        }
    }
    (value.to_string(), vec![])
}
pub(super) fn result_content(step: &Value) -> (String, Vec<Image>) {
    let Some(target) = step
        .get("result")
        .or_else(|| step.get("output"))
        .or_else(|| step.get("content"))
    else {
        return ("{}".into(), vec![]);
    };
    let (mut text, images) = result_target(target);
    image_headers(&mut text, &images);
    if text.trim().is_empty() && images.is_empty() {
        text = "{}".into();
    }
    (text, images)
}
fn detected(raw: &str) -> Provider {
    if crate::translate::openai::valid_gpt_signature(raw) {
        Provider::Gpt
    } else if signature::normalize_meta(raw).is_some() {
        Provider::Meta
    } else {
        signature::detect(raw)
    }
}
pub(super) fn parse_signature(raw: &str) -> (Vec<u8>, String) {
    let s = raw.trim();
    if s.is_empty() {
        return (vec![], String::new());
    }
    for (prefix, kind) in [
        ("sealed.v1.", "sealed"),
        ("claude#", "anthropic"),
        ("gpt#", "openai"),
        ("gemini#", "gemini"),
    ] {
        if let Some(rest) = s.strip_prefix(prefix) {
            return (
                if prefix == "sealed.v1." { s } else { rest }
                    .as_bytes()
                    .to_vec(),
                kind.into(),
            );
        }
    }
    let kind = |provider| match provider {
        Provider::Claude => Some("anthropic"),
        Provider::Gpt => Some("openai"),
        Provider::Gemini => Some("gemini"),
        _ => None,
    };
    if let Some(kind) = kind(detected(s)) {
        return (s.as_bytes().to_vec(), kind.into());
    }
    if detected(s) == Provider::Meta {
        return (vec![], String::new());
    }
    if s.starts_with("AY") {
        return (s.as_bytes().to_vec(), "gemini".into());
    }
    if let Ok(decoded) = STANDARD.decode(s) {
        if !decoded.is_empty() {
            let decoded_text = String::from_utf8_lossy(&decoded);
            if let Some(inner) = decoded_text.strip_prefix("cpa-codex-gemini-carrier-v1:") {
                let inner = inner.trim();
                if inner.starts_with("sealed.v1.") {
                    return (inner.as_bytes().to_vec(), "sealed".into());
                }
                return kind(detected(inner))
                    .map(|k| (inner.as_bytes().to_vec(), k.into()))
                    .unwrap_or_default();
            }
            if decoded_text.starts_with("sealed.v1.") {
                return (decoded, "sealed".into());
            }
            match detected(&decoded_text) {
                Provider::Claude => return (decoded, "anthropic".into()),
                Provider::Gpt => return (decoded, "openai".into()),
                Provider::Gemini => return (s.as_bytes().to_vec(), "gemini".into()),
                Provider::Meta => return (vec![], String::new()),
                _ => {}
            }
            if decoded_text.starts_with("CAQS") || decoded_text.starts_with("CAIS") {
                return (decoded, "anthropic".into());
            }
            if decoded_text.starts_with("gAAAA") {
                return (decoded, "openai".into());
            }
            if decoded[0] == 1 {
                return (s.as_bytes().to_vec(), "gemini".into());
            }
        }
    }
    let kind = if s.starts_with("CAQS") || s.starts_with("CAIS") {
        "anthropic"
    } else if s.starts_with("gAAAA") {
        "openai"
    } else {
        "sealed"
    };
    (s.as_bytes().to_vec(), kind.into())
}
pub(super) fn supplement(original: &Value, prompts: &mut [Prompt]) {
    let Some(messages) = original["messages"].as_array() else {
        return;
    };
    let mut assistants = Vec::new();
    let mut users = Vec::new();
    let mut tool_images = BTreeMap::<&str, Vec<Image>>::new();
    for message in messages {
        match string(message, &["/role"]).to_ascii_lowercase().as_str() {
            "assistant" => {
                let mut meta = (vec![], String::new(), String::new());
                if let Some(parts) = message["content"].as_array() {
                    for part in parts {
                        if part["type"] == "thinking" {
                            let (bytes, kind) = parse_signature(string(part, &["/signature"]));
                            if !bytes.is_empty() {
                                meta.0 = bytes;
                                meta.1 = kind;
                            }
                            if let Some(thinking) =
                                part["thinking"].as_str().filter(|s| !s.is_empty())
                            {
                                meta.2 = thinking.into();
                            }
                        }
                    }
                }
                assistants.push(meta);
            }
            "user" => {
                let mut images = Vec::new();
                if let Some(parts) = message["content"].as_array() {
                    for part in parts {
                        if part["type"] == "tool_result" {
                            let id = string(part, &["/tool_use_id", "/id"]);
                            let imgs = part["content"]
                                .as_array()
                                .map(|a| a.iter().filter_map(image).collect::<Vec<_>>())
                                .unwrap_or_else(|| image(part).into_iter().collect());
                            if !id.is_empty() {
                                tool_images.entry(id).or_default().extend(imgs);
                            }
                        } else if let Some(img) = image(part) {
                            images.push(img);
                        }
                    }
                }
                users.push(images);
            }
            "tool" => {
                let id = string(message, &["/tool_call_id", "/id"]);
                let imgs = message["content"]
                    .as_array()
                    .map(|a| a.iter().filter_map(image).collect::<Vec<_>>())
                    .unwrap_or_else(|| image(message).into_iter().collect());
                if !id.is_empty() {
                    tool_images.entry(id).or_default().extend(imgs);
                }
            }
            _ => {}
        }
    }
    let (mut assistant, mut user) = (0, 0);
    for prompt in prompts {
        if prompt.source == 2 {
            if let Some((sig, kind, thinking)) = assistants.get(assistant) {
                if prompt.signature.is_empty() {
                    prompt.signature = sig.clone();
                    prompt.signature_type = kind.clone();
                }
                if prompt.thinking.is_empty() {
                    prompt.thinking = thinking.clone();
                }
            }
            assistant += 1;
        } else if prompt.source == 1 && prompt.original_tool_call_id.is_none() {
            if prompt.images.is_empty() {
                if let Some(images) = users.get(user) {
                    prompt.images = images.clone();
                    image_headers(&mut prompt.content, &prompt.images);
                }
            }
            user += 1;
        } else if prompt.source == 4 || prompt.original_tool_call_id.is_some() {
            let id = prompt
                .original_tool_call_id
                .as_deref()
                .unwrap_or(&prompt.tool_call_id);
            if prompt.images.is_empty() {
                if let Some(images) = tool_images.get(id) {
                    prompt.images = images.clone();
                    image_headers(&mut prompt.content, &prompt.images);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn media_and_tool_business_objects_keep_source_shapes() {
        let (text, images, dropped) = step_content(
            &json!({"content":[{"type":"input_image","fileUri":"data:image/webp;base64,opaque-source-data"},{"type":"audio","data":"not-text"},{"text":"hello"}]}),
        );
        assert_eq!(images[0].data, "opaque-source-data");
        assert_eq!(text, "[Image 1: pasted_image_1.webp]\n\nhello");
        assert_eq!(dropped, "audio");
        let (text, images) = result_content(
            &json!({"result":[{"type":"text","text":"yes"},{"content":{"amount":7}},{"type":"image","inline_data":{"data":"xx","mime_type":"image/gif"}}]}),
        );
        assert_eq!(text, "[Image 1: pasted_image_1.gif]\n\nyes\n{\"amount\":7}");
        assert_eq!(images.len(), 1);
        assert_eq!(
            result_content(&json!({"result":{"content":"business","other":1}})).0,
            "{\"content\":\"business\",\"other\":1}"
        );
    }
    #[test]
    fn signatures_decode_carriers_without_foreign_meta_replay() {
        for (raw, expected, kind) in [
            ("claude#opaque", "opaque", "anthropic"),
            ("gpt#opaque", "opaque", "openai"),
            ("sealed.v1.opaque", "sealed.v1.opaque", "sealed"),
        ] {
            let (bytes, actual) = parse_signature(raw);
            assert_eq!(bytes, expected.as_bytes());
            assert_eq!(actual, kind);
        }
        let carrier = STANDARD.encode("cpa-codex-gemini-carrier-v1:sealed.v1.inner");
        assert_eq!(
            parse_signature(&carrier),
            (b"sealed.v1.inner".to_vec(), "sealed".into())
        );
    }
}
