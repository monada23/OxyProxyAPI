use serde_json::Value;
use std::fmt::Write as _;

/// Edits the first YAML document while leaving comments, untouched lines, and
/// later documents unchanged. Config mappings use path segments, never indexes.
pub(super) fn edit_yaml(
    bytes: &[u8],
    path: &[String],
    value: Option<&Value>,
    merge: bool,
) -> Result<Vec<u8>, String> {
    let mut documents: Vec<Value> = {
        let text = super::value::decode_yaml(bytes).map_err(|error| error.to_string())?;
        serde_saphyr::from_multiple(&text).map_err(|error| error.to_string())?
    };
    let root = documents
        .drain(..)
        .next()
        .ok_or_else(|| "configuration is empty".to_owned())?;
    if !root.is_object() {
        return Err("configuration document must be a mapping".into());
    }

    let mut current = bytes.to_vec();
    match value {
        None => {
            if path.is_empty() {
                return Err("cannot delete config root".into());
            }
            let text = super::value::decode_yaml(&current).map_err(|error| error.to_string())?;
            current = delete_path_text(&text, &current, path)?;
        }
        Some(update) if path.is_empty() && !merge => {
            if !update.is_object() {
                return Err("configuration document must be a mapping".into());
            }
            let text = super::value::decode_yaml(&current).map_err(|error| error.to_string())?;
            current = replace_root(&current, &text, update)?;
        }
        Some(update) if update.is_object() && merge => {
            for (key, child) in update.as_object().expect("checked object") {
                let mut child_path = path.to_vec();
                child_path.push(key.clone());
                current = set_current(current, &child_path, child)?;
            }
        }
        Some(update) => current = set_current(current, path, update)?,
    }
    super::Config::parse_yaml(&current).map_err(|error| error.to_string())?;
    Ok(current)
}

fn set_current(bytes: Vec<u8>, path: &[String], value: &Value) -> Result<Vec<u8>, String> {
    let text = super::value::decode_yaml(&bytes).map_err(|error| error.to_string())?;
    set_path_text(&text, &bytes, path, value)
}

fn replace_root(bytes: &[u8], text: &str, root: &Value) -> Result<Vec<u8>, String> {
    let mut output = encode_value(root)?;
    output.push('\n');
    output.push_str(&text[suffix_offset(text)..]);
    encode_text(&output, bytes)
}

fn set_path_text(
    text: &str,
    bytes: &[u8],
    path: &[String],
    value: &Value,
) -> Result<Vec<u8>, String> {
    if path.is_empty() {
        return replace_root(bytes, text, value);
    }
    let lines = split_lines(text);
    let entries = scan_entries(&lines);
    if let Some(entry) = entries.iter().find(|entry| entry.path == path) {
        return replace_entry(bytes, &lines, entry, value);
    }
    insert_entry(bytes, &lines, &entries, path, value)
}

fn delete_path_text(text: &str, bytes: &[u8], path: &[String]) -> Result<Vec<u8>, String> {
    let lines = split_lines(text);
    let entries = scan_entries(&lines);
    let Some(entry) = entries.iter().find(|entry| entry.path == path) else {
        return Err("not_found".into());
    };
    let mut output = String::with_capacity(text.len());
    for (index, line) in lines.iter().enumerate() {
        if index < entry.line || index >= entry.end {
            output.push_str(line);
        }
    }
    encode_text(&output, bytes)
}

#[derive(Clone)]
struct Entry {
    path: Vec<String>,
    line: usize,
    end: usize,
    indent: usize,
    value_start: usize,
}

fn split_lines(text: &str) -> Vec<&str> {
    text.split_inclusive('\n').collect()
}

fn scan_entries(lines: &[&str]) -> Vec<Entry> {
    let mut entries = Vec::<Entry>::new();
    let mut stack = Vec::<(usize, String)>::new();
    let mut block_parent: Option<usize> = None;
    let mut has_content = false;
    let mut document_end = lines.len();
    for (index, line) in lines.iter().enumerate() {
        let raw = line.trim_end_matches(['\r', '\n']);
        let indent = raw.bytes().take_while(|byte| *byte == b' ').count();
        let trimmed = &raw[indent..];
        if let Some(parent_indent) = block_parent {
            if trimmed.is_empty() || indent > parent_indent {
                continue;
            }
            block_parent = None;
        }
        if trimmed == "..." {
            document_end = index;
            break;
        }
        if trimmed == "---" || trimmed.starts_with("--- ") || trimmed.starts_with("---\t") {
            if has_content {
                document_end = index;
                break;
            }
            continue;
        }
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        has_content = true;
        if trimmed.starts_with('-') {
            continue;
        }
        let Some(colon) = mapping_colon(trimmed) else {
            continue;
        };
        let key = decode_key(trimmed[..colon].trim());
        while stack.last().is_some_and(|(level, _)| *level >= indent) {
            stack.pop();
        }
        let mut path: Vec<_> = stack.iter().map(|(_, key)| key.clone()).collect();
        path.push(key.clone());
        entries.push(Entry {
            path,
            line: index,
            end: document_end,
            indent,
            value_start: indent + colon + 1,
        });
        let rest = trimmed[colon + 1..].trim();
        if rest.is_empty() {
            stack.push((indent, key));
        } else if is_block_scalar(rest) {
            block_parent = Some(indent);
        }
    }
    for index in 0..entries.len() {
        let indent = entries[index].indent;
        entries[index].end = entries[index + 1..]
            .iter()
            .find(|next| next.indent <= indent)
            .map_or(document_end, |next| next.line);
    }
    entries
}

fn mapping_colon(line: &str) -> Option<usize> {
    let mut quote = None;
    let mut escaped = false;
    for (index, ch) in line.char_indices() {
        if let Some(active) = quote {
            if active == '"' && ch == '\\' && !escaped {
                escaped = true;
                continue;
            }
            if ch == active && !escaped {
                quote = None;
            }
            escaped = false;
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            ':' if line[index + ch.len_utf8()..]
                .chars()
                .next()
                .is_some_and(char::is_whitespace)
                || index + 1 == line.len() =>
            {
                return Some(index);
            }
            _ => {}
        }
    }
    None
}

fn decode_key(key: &str) -> String {
    if key.starts_with('"') {
        return serde_json::from_str(key).unwrap_or_else(|_| key.trim_matches('"').to_owned());
    }
    if key.starts_with('\'') && key.ends_with('\'') {
        return key[1..key.len() - 1].replace("''", "'");
    }
    key.to_owned()
}

fn is_block_scalar(value: &str) -> bool {
    let value = value.split('#').next().unwrap_or("").trim();
    value.starts_with('|') || value.starts_with('>')
}

fn replace_entry(
    bytes: &[u8],
    lines: &[&str],
    entry: &Entry,
    value: &Value,
) -> Result<Vec<u8>, String> {
    let line = lines[entry.line];
    let raw = line.trim_end_matches(['\r', '\n']);
    let newline = &line[raw.len()..];
    let colon = mapping_colon(&raw[entry.indent..])
        .ok_or_else(|| "invalid mapping key".to_owned())?
        + entry.indent;
    let suffix = inline_comment(&raw[entry.value_start..]);
    let mut replacement = String::with_capacity(raw.len());
    replacement.push_str(&raw[..colon + 1]);
    replacement.push(' ');
    replacement.push_str(&encode_value(value)?);
    if let Some(comment) = suffix {
        replacement.push(' ');
        replacement.push_str(comment);
    }
    replacement.push_str(newline);
    let mut output = String::with_capacity(bytes.len() + replacement.len());
    for (index, line) in lines.iter().enumerate() {
        if index == entry.line {
            output.push_str(&replacement);
        } else if index < entry.line || index >= entry.end {
            output.push_str(line);
        }
    }
    encode_text(&output, bytes)
}

fn inline_comment(value: &str) -> Option<&str> {
    let mut quote = None;
    let mut escaped = false;
    let mut flow = 0i32;
    for (index, ch) in value.char_indices() {
        if let Some(active) = quote {
            if active == '"' && ch == '\\' && !escaped {
                escaped = true;
                continue;
            }
            if ch == active && !escaped {
                quote = None;
            }
            escaped = false;
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            '[' | '{' => flow += 1,
            ']' | '}' => flow -= 1,
            '#' if flow == 0
                && (index == 0
                    || value[..index]
                        .chars()
                        .next_back()
                        .is_some_and(char::is_whitespace)) =>
            {
                return Some(&value[index..]);
            }
            _ => {}
        }
    }
    None
}

fn insert_entry(
    bytes: &[u8],
    lines: &[&str],
    entries: &[Entry],
    path: &[String],
    value: &Value,
) -> Result<Vec<u8>, String> {
    let parent = &path[..path.len() - 1];
    let existing_parent_len = (0..=parent.len())
        .rev()
        .find(|length| *length == 0 || entries.iter().any(|entry| entry.path == parent[..*length]))
        .ok_or_else(|| "invalid_path".to_owned())?;
    let (insert_at, indent) = if existing_parent_len == 0 {
        (first_document_line_end(lines), 0)
    } else {
        let parent_entry = entries
            .iter()
            .find(|entry| entry.path == parent[..existing_parent_len])
            .expect("found above");
        let line = lines[parent_entry.line].trim();
        let colon = mapping_colon(line).ok_or_else(|| "invalid_path".to_owned())?;
        if !line[colon + 1..].trim().is_empty() {
            return Err("invalid_path".into());
        }
        let child_indent = entries
            .iter()
            .find(|entry| {
                entry.path.len() == existing_parent_len + 1
                    && entry.path.starts_with(&parent[..existing_parent_len])
            })
            .map_or(parent_entry.indent + 2, |entry| entry.indent);
        (parent_entry.end, child_indent)
    };
    let first_missing = &path[existing_parent_len];
    let mut nested = value.clone();
    for key in path[existing_parent_len + 1..].iter().rev() {
        let mut mapping = serde_json::Map::new();
        mapping.insert(key.clone(), nested);
        nested = Value::Object(mapping);
    }
    let key = if first_missing.contains(':')
        || first_missing.contains('#')
        || first_missing.contains(' ')
    {
        serde_json::to_string(first_missing).map_err(|error| error.to_string())?
    } else {
        first_missing.clone()
    };
    let mut insertion = String::new();
    for _ in 0..indent {
        insertion.push(' ');
    }
    write!(insertion, "{key}: {}\n", encode_value(&nested)?).map_err(|error| error.to_string())?;
    let original = super::value::decode_yaml(bytes).map_err(|error| error.to_string())?;
    let offset = lines
        .iter()
        .take(insert_at)
        .map(|line| line.len())
        .sum::<usize>();
    let mut output = String::with_capacity(bytes.len() + insertion.len());
    output.push_str(&original[..offset]);
    if offset > 0 && !output.ends_with('\n') {
        output.push('\n');
    }
    output.push_str(&insertion);
    output.push_str(&original[offset..]);
    encode_text(&output, bytes)
}

fn first_document_line_end(lines: &[&str]) -> usize {
    let mut has_content = false;
    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed == "..." {
            return index;
        }
        if trimmed == "---" || trimmed.starts_with("--- ") {
            if has_content {
                return index;
            }
            continue;
        }
        if !trimmed.is_empty() && !trimmed.starts_with('#') {
            has_content = true;
        }
    }
    lines.len()
}

fn suffix_offset(text: &str) -> usize {
    let lines = split_lines(text);
    let mut block_parent: Option<usize> = None;
    let mut has_content = false;
    let mut offset = 0;
    for line in lines {
        let raw = line.trim_end_matches(['\r', '\n']);
        let indent = raw.bytes().take_while(|byte| *byte == b' ').count();
        let trimmed = &raw[indent..];
        if let Some(parent_indent) = block_parent {
            if trimmed.is_empty() || indent > parent_indent {
                offset += line.len();
                continue;
            }
            block_parent = None;
        }
        if trimmed == "..." {
            return offset + line.len();
        }
        if trimmed == "---" || trimmed.starts_with("--- ") || trimmed.starts_with("---\t") {
            if has_content {
                return offset;
            }
            offset += line.len();
            continue;
        }
        if !trimmed.is_empty() && !trimmed.starts_with('#') {
            has_content = true;
            if let Some(colon) = mapping_colon(trimmed) {
                if is_block_scalar(trimmed[colon + 1..].trim()) {
                    block_parent = Some(indent);
                }
            }
        }
        offset += line.len();
    }
    text.len()
}

fn encode_value(value: &Value) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| error.to_string())
}

fn encode_text(text: &str, original: &[u8]) -> Result<Vec<u8>, String> {
    if original.starts_with(&[0xef, 0xbb, 0xbf]) {
        let mut result = vec![0xef, 0xbb, 0xbf];
        result.extend_from_slice(text.as_bytes());
        return Ok(result);
    }
    let (bom, little_endian) = if original.starts_with(&[0xff, 0xfe]) {
        (Some([0xff, 0xfe]), true)
    } else if original.starts_with(&[0xfe, 0xff]) {
        (Some([0xfe, 0xff]), false)
    } else {
        (None, false)
    };
    let Some(bom) = bom else {
        return Ok(text.as_bytes().to_vec());
    };
    let mut result = Vec::with_capacity(text.encode_utf16().count() * 2 + 2);
    result.extend_from_slice(&bom);
    for unit in text.encode_utf16() {
        let encoded = if little_endian {
            unit.to_le_bytes()
        } else {
            unit.to_be_bytes()
        };
        result.extend_from_slice(&encoded);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping_edits_preserve_inline_comments_and_later_documents() {
        let source = b"# head\nserver:\n  port: 8317 # preserve\nuntouched: true\n---\nopaque: \"byte exact\"\n";
        let output = edit_yaml(
            source,
            &["server".into(), "port".into()],
            Some(&Value::from(8318)),
            false,
        )
        .unwrap();
        assert_eq!(output, b"# head\nserver:\n  port: 8318 # preserve\nuntouched: true\n---\nopaque: \"byte exact\"\n");
    }

    #[test]
    fn new_mapping_path_and_utf16_keep_valid_document_stream() {
        let source = b"\xff\xfe"
            .iter()
            .copied()
            .chain(
                "server:\n  port: 8317\n---\nopaque: 1\n"
                    .encode_utf16()
                    .flat_map(u16::to_le_bytes),
            )
            .collect::<Vec<_>>();
        let updated = edit_yaml(
            &source,
            &["server".into(), "host".into()],
            Some(&Value::from("127.0.0.1")),
            false,
        )
        .unwrap();
        let text = super::super::value::decode_yaml(&updated).unwrap();
        assert!(text.contains("host: \"127.0.0.1\""));
        assert!(text.ends_with("---\nopaque: 1\n"));
    }
}
