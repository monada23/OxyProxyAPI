// Native Claude web-search projection from the pinned Antigravity translator.
use bytes::Bytes;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};

fn typed(tool: &Value) -> bool {
    matches!(tool["type"].as_str(), Some("web_search_20250305" | "web_search_20260209"))
}

pub(super) fn enabled(original: &[u8], translated: &[u8]) -> bool {
    let original: Value = serde_json::from_slice(original).unwrap_or(Value::Null);
    let translated: Value = serde_json::from_slice(translated).unwrap_or(Value::Null);
    original["tools"].as_array().is_some_and(|tools| tools.iter().any(typed))
        && translated.pointer("/request/tools").and_then(Value::as_array)
            .is_some_and(|tools| tools.iter().any(|tool| tool.get("googleSearch").is_some()))
}

pub(super) fn request(model: &str, input: &Value, supported: bool) -> Option<Value> {
    let tools = input["tools"].as_array()?;
    if !supported || tools.is_empty() || !tools.iter().all(typed) {
        return None;
    }
    let choice = &input["tool_choice"];
    let allowed = match choice {
        Value::Null => input.get("tool_choice").is_none(),
        Value::String(s) => matches!(s.as_str(), "" | "auto" | "any"),
        Value::Object(_) => match choice["type"].as_str().unwrap_or("") {
            "" | "auto" | "any" => true,
            "tool" => choice["name"] == "web_search",
            _ => false,
        },
        _ => false,
    };
    if !allowed { return None; }
    let query = input["messages"].as_array().into_iter().flatten().rev()
        .filter(|m| matches!(m["role"].as_str(), None | Some("" | "user")))
        .map(|m| match &m["content"] {
            Value::String(s) => s.trim().to_owned(),
            Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str())
                .map(str::trim).filter(|s| !s.is_empty()).collect::<Vec<_>>().join("\n"),
            _ => String::new(),
        }).find(|s| !s.is_empty()).unwrap_or_default();
    let max = tools.iter().filter_map(|t| t["max_uses"].as_i64()).find(|n| *n > 0).unwrap_or(5);
    let domains: Vec<_> = tools[0]["allowed_domains"].as_array().into_iter().flatten()
        .filter_map(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).collect();
    let mut out = json!({"model":model,"requestType":"web_search","request":{
        "contents":[{"role":"user","parts":[{"text":query}]}],
        "systemInstruction":{"role":"user","parts":[{"text":"You are a search engine bot. You will be given a query from a user. Your task is to search the web for relevant information that will help the user. You MUST perform a web search. Do not respond or interact with the user, please respond as if they typed the query into a search bar."}]},
        "tools":[{"googleSearch":{"enhancedContent":{"imageSearch":{"maxResultCount":max}}}}],
        "generationConfig":{"candidateCount":1}}});
    if !domains.is_empty() { out["request"]["tools"][0]["googleSearch"]["includedDomains"] = json!(domains); }
    Some(out)
}

pub(super) fn metadata(root: &Value) -> &Value {
    root.pointer("/response/candidates/0/groundingMetadata")
        .or_else(|| root.pointer("/candidates/0/groundingMetadata")).unwrap_or(&Value::Null)
}

pub(super) fn valid(meta: &Value) -> bool {
    meta.is_object() && (meta["webSearchQueries"].as_array().is_some_and(|qs| qs.iter()
        .any(|q| q.as_str().is_some_and(|s| !s.trim().is_empty())))
        || meta["groundingChunks"].as_array().is_some_and(|cs| cs.iter()
            .any(|c| c["web"]["uri"].as_str().is_some_and(|s| !s.trim().is_empty()))))
}

pub(super) fn text(root: &Value) -> String {
    let parts = root.pointer("/response/candidates/0/content/parts").filter(|p| p.is_array())
        .or_else(|| root.pointer("/candidates/0/content/parts"));
    parts.and_then(Value::as_array).into_iter().flatten()
        .filter(|p| p["thought"] != true && p.get("functionCall").is_none())
        .filter_map(|p| p["text"].as_str()).collect()
}

pub(super) fn content(text: &str, meta: &Value) -> Vec<Value> {
    static IDS: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default().as_nanos();
    let id = format!("srvtoolu_{nanos}_{}", IDS.fetch_add(1, Ordering::Relaxed) + 1);
    let mut tool = json!({"type":"server_tool_use","id":id,"name":"web_search","input":{}});
    if let Some(query) = meta["webSearchQueries"].as_array().into_iter().flatten()
        .filter_map(Value::as_str).map(str::trim).find(|s| !s.is_empty()) {
        tool["input"]["query"] = json!(query);
    }
    let chunks = meta["groundingChunks"].as_array().map(Vec::as_slice).unwrap_or_default();
    let mut results = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for chunk in chunks {
        let web = &chunk["web"];
        let url = web["uri"].as_str().unwrap_or("").trim();
        if url.is_empty() || !seen.insert(url) { continue; }
        let mut result = json!({"type":"web_search_result","page_age":null,"url":url});
        if let Some(title) = web.get("title") { result["title"] = json!(title.as_str().unwrap_or("")); }
        results.push(result);
    }
    let mut out = vec![tool, json!({"type":"web_search_tool_result","tool_use_id":id,"content":results})];
    let mut supports: Vec<_> = meta["groundingSupports"].as_array().into_iter().flatten()
        .filter(|s| s.get("segment").is_some()).collect();
    supports.sort_by_key(|s| s["segment"]["startIndex"].as_i64().unwrap_or(0));
    let mut last = 0;
    for support in supports {
        let start = support["segment"]["startIndex"].as_i64().unwrap_or(0).clamp(0, text.len() as i64) as usize;
        let end = support["segment"]["endIndex"].as_i64().unwrap_or(0).clamp(0, text.len() as i64) as usize;
        if end <= start || end <= last { continue; }
        if start > last { out.push(json!({"type":"text","text":String::from_utf8_lossy(&text.as_bytes()[last..start])})); }
        // The source offsets are bytes, not Unicode scalar indices; Go replaces cut UTF-8 on JSON encoding.
        let cited = String::from_utf8_lossy(&text.as_bytes()[start.max(last)..end]);
        let mut block = json!({"type":"text","text":cited});
        let refs: Vec<_> = support["groundingChunkIndices"].as_array().into_iter().flatten()
            .filter_map(|i| i.as_i64()).filter_map(|i| usize::try_from(i).ok())
            .filter_map(|i| chunks.get(i)).collect();
        if let Some(first) = refs.first() {
            let title = refs.iter().filter_map(|c| c["web"]["title"].as_str()).find(|s| !s.is_empty()).unwrap_or("");
            block["citations"] = json!([{"type":"web_search_result_location","cited_text":cited,
                "url":first["web"]["uri"].as_str().unwrap_or(""),"title":title}]);
        }
        out.push(block);
        last = end;
    }
    if last < text.len() { out.push(json!({"type":"text","text":String::from_utf8_lossy(&text.as_bytes()[last..])})); }
    out
}

pub(super) fn event(name: &str, value: Value) -> Bytes {
    Bytes::from(format!("event: {name}\ndata: {value}\n\n"))
}

pub(super) fn stream_blocks(start: usize, blocks: &[Value]) -> Vec<Bytes> {
    let mut out = Vec::new();
    for (offset, block) in blocks.iter().enumerate() {
        let index = start + offset;
        let kind = block["type"].as_str().unwrap_or("");
        let mut initial = block.clone();
        match kind {
            "server_tool_use" => initial["input"] = json!({}),
            "text" => {
                initial["text"] = json!("");
                if initial.get("citations").is_some() { initial["citations"] = json!([]); }
            }
            _ => {},
        }
        out.push(event("content_block_start", json!({"type":"content_block_start","index":index,"content_block":initial})));
        if kind == "server_tool_use" && block["input"].get("query").is_some() {
            out.push(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":block["input"].to_string()}})));
        }
        if kind == "text" {
            for citation in block["citations"].as_array().into_iter().flatten() {
                out.push(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"citations_delta","citation":citation}})));
            }
            let mut chars = block["text"].as_str().unwrap_or("").chars().peekable();
            while chars.peek().is_some() {
                let fragment: String = chars.by_ref().take(50).collect();
                out.push(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":fragment}})));
            }
        }
        out.push(event("content_block_stop", json!({"type":"content_block_stop","index":index})));
    }
    out
}

#[derive(Default)]
pub(super) struct Stream {
    pub enabled: Option<bool>,
    pub grounded: bool,
    pub buffered: String,
}

pub(super) fn message_metadata(output: &mut Value, root: &Value) {
    static IDS: AtomicU64 = AtomicU64::new(0);
    output["id"] = json!(root.pointer("/response/responseId").and_then(Value::as_str)
        .filter(|s| !s.is_empty()).map(str::to_owned).unwrap_or_else(|| {
            let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos();
            format!("msg_{nanos:x}_{}", IDS.fetch_add(1, Ordering::Relaxed) + 1)
        }));
    output["model"] = json!(root.pointer("/response/modelVersion").and_then(Value::as_str).unwrap_or(""));
    let usage = root.pointer("/response/usageMetadata").filter(|u| u.is_object())
        .or_else(|| root.get("usageMetadata")).unwrap_or(&Value::Null);
    let prompt = usage["promptTokenCount"].as_i64().unwrap_or(0);
    let cached = usage["cachedContentTokenCount"].as_i64().unwrap_or(0);
    let thoughts = usage["thoughtsTokenCount"].as_i64().unwrap_or(0);
    let total = usage["totalTokenCount"].as_i64().unwrap_or(0);
    let mut candidates = usage["candidatesTokenCount"].as_i64().unwrap_or(0);
    if candidates == 0 && total > 0 { candidates = (total - prompt - thoughts).max(0); }
    output["usage"] = json!({"input_tokens":(prompt-cached).max(0),"output_tokens":candidates+thoughts});
    if cached > 0 { output["usage"]["cache_read_input_tokens"] = json!(cached); }
}
