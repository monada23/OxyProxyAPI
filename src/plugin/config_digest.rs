use std::{cmp::Ordering, fmt::Write, sync::LazyLock};

use regex::Regex;
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Runtime plugin configs are JSON-serialized `Config` values, not arbitrary YAML nodes.
/// Match yaml.v3 v3.0.1's map[string]any decode/marshal, including its emitter quirks.
pub(crate) fn digest(raw: &[u8]) -> Result<String, String> {
    let value = if raw.iter().all(u8::is_ascii_whitespace) {
        Value::Null
    } else {
        serde_json::from_slice::<Value>(raw).map_err(|error| error.to_string())?
    };
    let mut yaml = String::new();
    match &value {
        Value::Null => yaml.push_str("{}"),
        Value::Object(values) => emit_map(&mut yaml, values, 0)?,
        _ => return Err("plugin config must be a JSON object or null".into()),
    }
    if !yaml.chars().next_back().is_some_and(is_break) {
        yaml.push('\n');
    }
    let mut result = String::with_capacity(64);
    for byte in Sha256::digest(yaml.as_bytes()) {
        write!(result, "{byte:02x}").expect("writing a String cannot fail");
    }
    Ok(result)
}

fn indent(out: &mut String, depth: usize) {
    if !out.is_empty() && !out.chars().next_back().is_some_and(is_break) {
        out.push('\n');
    }
    out.extend(std::iter::repeat_n(' ', depth));
}

fn emit_map(
    out: &mut String,
    values: &serde_json::Map<String, Value>,
    depth: usize,
) -> Result<(), String> {
    if values.is_empty() {
        out.push_str("{}");
        return Ok(());
    }
    let mut keys = Vec::with_capacity(values.len());
    for key in values.keys() {
        let chars: Vec<_> = key.chars().collect();
        let mut number = 0_i64;
        for &ch in &chars {
            if is_digit(ch) {
                // shortcut: yaml.v3 ordering can wrap and become nondeterministic; revisit with an upstream canonical digest.
                number = number
                    .checked_mul(10)
                    .and_then(|number| {
                        number.checked_add(i64::from(ch as u32) - i64::from('0' as u32))
                    })
                    .ok_or_else(|| {
                        "plugin config digest canonicalization: numeric key run exceeds int64"
                            .to_owned()
                    })?;
            } else {
                number = 0;
            }
        }
        keys.push((key, chars));
    }
    keys.sort_unstable_by(|(_, a), (_, b)| key_cmp(a, b));
    for (index, (key, _)) in keys.into_iter().enumerate() {
        if index != 0 {
            indent(out, depth);
        }
        let simple = key.len() <= 128 && !key.chars().any(is_break);
        if !simple {
            out.push_str("? ");
        }
        emit_string(out, key, (depth / 4 + 1) * 4);
        if !simple {
            indent(out, depth);
        }
        out.push(':');
        emit_value(out, &values[key], depth, false)?;
    }
    Ok(())
}

fn emit_value(
    out: &mut String,
    value: &Value,
    depth: usize,
    sequence_item: bool,
) -> Result<(), String> {
    let nested = if sequence_item {
        depth + 2
    } else {
        (depth / 4 + 1) * 4
    };
    match value {
        Value::Object(values) if !values.is_empty() => {
            if sequence_item {
                out.push(' ');
            } else {
                indent(out, nested);
            }
            emit_map(out, values, nested)
        }
        Value::Array(values) if !values.is_empty() => {
            for (index, value) in values.iter().enumerate() {
                if sequence_item && index == 0 {
                    out.push(' ');
                } else {
                    indent(out, nested);
                }
                out.push('-');
                emit_value(out, value, nested, true)?;
            }
            Ok(())
        }
        _ => {
            out.push(' ');
            match value {
                Value::Null => out.push_str("null"),
                Value::Bool(true) => out.push_str("true"),
                Value::Bool(false) => out.push_str("false"),
                Value::Number(value) => emit_number(out, &value.to_string()),
                Value::String(value) => emit_string(out, value, nested),
                Value::Object(_) => out.push_str("{}"),
                Value::Array(_) => out.push_str("[]"),
            }
            Ok(())
        }
    }
}

// Port of yaml.v3 sorter.go's string-key comparison (not lexicographic ordering).
fn key_cmp(a: &[char], b: &[char]) -> Ordering {
    let mut digits = false;
    for i in 0..a.len().min(b.len()) {
        if a[i] == b[i] {
            digits = is_digit(a[i]);
            continue;
        }
        let al = is_letter(a[i]);
        let bl = is_letter(b[i]);
        if al && bl {
            return a[i].cmp(&b[i]);
        }
        if al || bl {
            return if digits { bl.cmp(&al) } else { al.cmp(&bl) };
        }
        let (mut an, mut bn) = (0_i64, 0_i64);
        if a[i] == '0' || b[i] == '0' {
            for ch in a[..i].iter().rev().take_while(|ch| is_digit(**ch)) {
                if *ch != '0' {
                    an = 1;
                    bn = 1;
                    break;
                }
            }
        }
        let (mut ai, mut bi) = (i, i);
        while ai < a.len() && is_digit(a[ai]) {
            an = an
                .checked_mul(10)
                .and_then(|n| n.checked_add(i64::from(a[ai] as u32) - i64::from('0' as u32)))
                .expect("numeric key runs validated before sorting");
            ai += 1;
        }
        while bi < b.len() && is_digit(b[bi]) {
            bn = bn
                .checked_mul(10)
                .and_then(|n| n.checked_add(i64::from(b[bi] as u32) - i64::from('0' as u32)))
                .expect("numeric key runs validated before sorting");
            bi += 1;
        }
        return an.cmp(&bn).then(ai.cmp(&bi)).then(a[i].cmp(&b[i]));
    }
    a.len().cmp(&b.len())
}

fn is_letter(ch: char) -> bool {
    static LETTER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{L}$").unwrap());
    ch.is_ascii_alphabetic() || (!ch.is_ascii() && LETTER.is_match(ch.encode_utf8(&mut [0; 4])))
}

fn is_digit(ch: char) -> bool {
    static DIGIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Nd}$").unwrap());
    ch.is_ascii_digit() || (!ch.is_ascii() && DIGIT.is_match(ch.encode_utf8(&mut [0; 4])))
}

fn emit_number(out: &mut String, raw: &str) {
    if let Ok(value) = raw.parse::<i64>() {
        write!(out, "{value}").unwrap();
    } else if let Ok(value) = raw.parse::<u64>() {
        write!(out, "{value}").unwrap();
    } else if let Ok(value) = raw.parse::<f64>()
        && value.is_finite()
    {
        // Go strconv.FormatFloat('g', -1, 64) switches at exponents -4 and 6.
        let scientific = format!("{value:e}");
        let (mantissa, exponent) = scientific.split_once('e').expect("scientific float");
        let exponent = exponent.parse::<i32>().expect("scientific exponent");
        if (-4..6).contains(&exponent) {
            write!(out, "{value}").unwrap();
        } else {
            out.push_str(mantissa);
            write!(out, "e{exponent:+03}").unwrap();
        }
    } else {
        // yaml.v3 leaves out-of-range numeric-looking scalars as strings.
        emit_string(out, raw, 0);
    }
}

fn is_break(ch: char) -> bool {
    matches!(ch, '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

fn printable(ch: char) -> bool {
    // yaml.v3's emitter deliberately escapes all supplementary-plane codepoints.
    matches!(ch, '\n' | '\u{20}'..='\u{7e}' | '\u{a0}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}')
        && ch != '\u{feff}'
}

fn emit_string(out: &mut String, value: &str, depth: usize) {
    let mut block_indicator = value.starts_with("---") || value.starts_with("...");
    let mut special = false;
    let mut tab = false;
    let mut line_break = false;
    let mut break_space = false;
    let mut space_break = false;
    let mut previous = None;
    let mut iter = value.chars().peekable();
    while let Some(ch) = iter.next() {
        let followed_by_blank = iter.peek().is_none_or(|ch| matches!(ch, ' ' | '\t'));
        if previous.is_none() {
            block_indicator |= matches!(
                ch,
                '#' | ','
                    | '['
                    | ']'
                    | '{'
                    | '}'
                    | '&'
                    | '*'
                    | '!'
                    | '|'
                    | '>'
                    | '\''
                    | '"'
                    | '%'
                    | '@'
                    | '`'
            ) || (matches!(ch, '?' | ':' | '-') && followed_by_blank);
        } else {
            block_indicator |= (ch == ':' && followed_by_blank)
                || (ch == '#'
                    && previous.is_some_and(|ch| matches!(ch, ' ' | '\t') || is_break(ch)));
        }
        if ch == '\t' {
            tab = true;
        } else if !printable(ch) {
            special = true;
        }
        line_break |= is_break(ch);
        break_space |= ch == ' ' && previous.is_some_and(is_break);
        space_break |= is_break(ch) && previous == Some(' ');
        previous = Some(ch);
    }
    let leading = value.starts_with(' ') || value.chars().next().is_some_and(is_break);
    let trailing_space = value.ends_with(' ');
    let trailing_break = value.chars().next_back().is_some_and(is_break);
    let plain = !value.is_empty()
        && !leading
        && !trailing_space
        && !trailing_break
        && !break_space
        && !space_break
        && !tab
        && !special
        && !line_break
        && !block_indicator;
    let literal = value.contains('\n') && !trailing_space && !space_break && !special;
    if literal {
        out.push('|');
        if leading {
            out.push('4');
        }
        if !trailing_break {
            out.push('-');
        } else if value.chars().rev().nth(1).is_none_or(is_break) {
            out.push('+');
        }
        let mut breaks = true;
        for ch in value.chars() {
            if is_break(ch) {
                // CR and NEL cannot reach this path; LS/PS are preserved by Go.
                out.push(ch);
                breaks = true;
            } else {
                if breaks {
                    indent(out, depth);
                }
                out.push(ch);
                breaks = false;
            }
        }
    } else if value.contains('\n')
        || special
        || tab
        || break_space
        || space_break
        || ambiguous(value)
    {
        out.push('"');
        for ch in value.chars() {
            match ch {
                '\0' => out.push_str(r"\0"),
                '\u{7}' => out.push_str(r"\a"),
                '\u{8}' => out.push_str(r"\b"),
                '\t' => out.push_str(r"\t"),
                '\n' => out.push_str(r"\n"),
                '\u{b}' => out.push_str(r"\v"),
                '\u{c}' => out.push_str(r"\f"),
                '\r' => out.push_str(r"\r"),
                '\u{1b}' => out.push_str(r"\e"),
                '"' => out.push_str("\\\""),
                '\\' => out.push_str(r"\\"),
                '\u{85}' => out.push_str(r"\N"),
                '\u{2028}' => out.push_str(r"\L"),
                '\u{2029}' => out.push_str(r"\P"),
                ch if !printable(ch) => {
                    let code = ch as u32;
                    if code <= 0xff {
                        write!(out, "\\x{code:02X}").unwrap();
                    } else if code <= 0xffff {
                        write!(out, "\\u{code:04X}").unwrap();
                    } else {
                        write!(out, "\\U{code:08X}").unwrap();
                    }
                }
                ch => out.push(ch),
            }
        }
        out.push('"');
    } else if plain {
        out.push_str(value);
    } else {
        out.push('\'');
        let mut breaks = false;
        for ch in value.chars() {
            if is_break(ch) {
                out.push(ch);
                breaks = true;
            } else {
                if breaks {
                    // yaml.v3 resets its column for LS/PS without emitting an LF.
                    out.extend(std::iter::repeat_n(' ', depth));
                    breaks = false;
                }
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
        }
        out.push('\'');
    }
}

fn ambiguous(value: &str) -> bool {
    static FLOAT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$").unwrap()
    });
    static BASE60: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[-+]?[0-9][0-9_]*(:[0-5]?[0-9])+(\.[0-9_]*)?$").unwrap());
    if matches!(
        value,
        "" | "~"
            | "null"
            | "Null"
            | "NULL"
            | "true"
            | "True"
            | "TRUE"
            | "false"
            | "False"
            | "FALSE"
            | ".nan"
            | ".NaN"
            | ".NAN"
            | ".inf"
            | ".Inf"
            | ".INF"
            | "+.inf"
            | "+.Inf"
            | "+.INF"
            | "-.inf"
            | "-.Inf"
            | "-.INF"
            | "y"
            | "Y"
            | "yes"
            | "Yes"
            | "YES"
            | "on"
            | "On"
            | "ON"
            | "n"
            | "N"
            | "no"
            | "No"
            | "NO"
            | "off"
            | "Off"
            | "OFF"
    ) || BASE60.is_match(value)
    {
        return true;
    }
    if !value.starts_with(|ch: char| ch.is_ascii_digit() || matches!(ch, '-' | '+' | '.')) {
        return false;
    }
    if timestamp(value) {
        return true;
    }
    if value.starts_with('.')
        && (value.ends_with('_')
            || value.as_bytes().windows(2).any(|pair| {
                (pair[0] == b'_' && !pair[1].is_ascii_digit())
                    || (pair[1] == b'_' && !pair[0].is_ascii_digit())
            }))
    {
        return false;
    }
    let plain = value.replace('_', "");
    let unsigned = plain.strip_prefix(['-', '+']).unwrap_or(&plain);
    let (radix, digits) = if let Some(digits) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        (16, digits)
    } else if let Some(digits) = unsigned
        .strip_prefix("0o")
        .or_else(|| unsigned.strip_prefix("0O"))
    {
        (8, digits)
    } else if let Some(digits) = unsigned
        .strip_prefix("0b")
        .or_else(|| unsigned.strip_prefix("0B"))
    {
        (2, digits)
    } else if unsigned.starts_with('0') && unsigned.len() > 1 {
        (8, &unsigned[1..])
    } else {
        (10, unsigned)
    };
    if let Ok(number) = u64::from_str_radix(digits, radix)
        && (!plain.starts_with('-') || number <= 1_u64 << 63)
        && (!plain.starts_with('+') || number <= i64::MAX as u64)
    {
        return true;
    }
    (FLOAT.is_match(&plain) || plain.starts_with('.'))
        && plain.parse::<f64>().is_ok_and(f64::is_finite)
}

fn timestamp(value: &str) -> bool {
    static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r"^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})(?:([Tt ])([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?)?$"
    ).unwrap()
    });
    let Some(captures) = TIMESTAMP.captures(value) else {
        return false;
    };
    let year = captures[1].parse().unwrap();
    let month = captures[2].parse().unwrap();
    let day = captures[3].parse().unwrap();
    if chrono::NaiveDate::from_ymd_opt(year, month, day).is_none() {
        return false;
    }
    let Some(separator) = captures.get(4) else {
        return true;
    };
    if captures[5].parse::<u8>().unwrap() > 23
        || captures[6].parse::<u8>().unwrap() > 59
        || captures[7].parse::<u8>().unwrap() > 59
    {
        return false;
    }
    match captures.get(8).map(|part| part.as_str()) {
        None => separator.as_str() == " ",
        Some(_) if separator.as_str() == " " => false,
        Some("Z") => true,
        Some(offset) => {
            offset[1..3].parse::<u8>().unwrap() <= 24 && offset[4..6].parse::<u8>().unwrap() <= 60
        }
    }
}

#[cfg(test)]
mod tests {
    use super::digest;

    // Generated with yaml.v3 v3.0.1 from CPA 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd:
    // yaml.Unmarshal(input, &map[string]any{}), yaml.Marshal(values), sha256.Sum256(raw).
    #[test]
    fn go_yaml_v3_config_digest_goldens() {
        for input in ["", "{}", "null"] {
            assert_eq!(
                digest(input.as_bytes()).unwrap(),
                "ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356"
            );
        }
        for (input, expected) in [
            (
                r#"{"z":[{"b":true,"a":null},[1,2],[],{}],"a":{"value":"ok","empty":{}}}"#,
                "af5a437de8eb5bdab4d5b3062bd266b72aa4dad35aa42f1d4ef28ff54b43c252",
            ),
            (
                r#"{"a10":10,"a2":2,"a01":1,"a1":1,"a001":1,"0":0,"10":10,"2":2,"a-1":1,"a_1":1,"a1a":1,"a1-":1,"ä2":2,"ä10":10,"中":1,"é":1,"é":1}"#,
                "c974146a189f9115ff45b7665c498941c335dc76e738e45e858c71e21d4a6054",
            ),
            (
                r#"{"strings":["true","True","tRuE","null","nUlL","yes","y","ON","1","01","1.0","1e3","1:20","2001-12-14","2001-2-3T1:2:3Z","2024-02-30","nan","inf",".NaN","=","<<",""," a","a ",":value","?value","---x","a: b","a # b","don't","é中😀"]}"#,
                "4fb4a2b39cd27a3883c5782c62ba7b41ae0f8e827cab235b6a81f97a5d131aec",
            ),
            (
                r#"{"lines":["one\ntwo","one\ntwo\n","one\n\n","\n","\n\n"," leading\nnext","one \ntwo","one\n ","one\tline\nnext","one\r\ntwo","a\u2028b","a\u0085b","a\u2029b","a\u0000b","a\ufeffb"]}"#,
                "c2bcf4497f0e13d74414752fcc3d00efdf55e416031faae3765225f39ef7acef",
            ),
            (
                r#"{"numbers":[-0,-0.0,1.0,1e-6,1e-5,0.0001,999999.0,1000000.0,1e23,1.2345678901234567,9223372036854775807,18446744073709551615,18446744073709551616,1e999]}"#,
                "58575c73479f08cdf8bbd16ffc1ef2ffad41ff4985995634686055cf9f33fd45",
            ),
            (
                r#"{"\nkey":"newline","xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx":1,"arr":[{"multiline":"a\nb","nested":[{"a":1,"b":[2,3]}]}]}"#,
                "0de84dc3feda98c1b40adbc4e6c8cf6174a1a15086cdeda4ad0c5f89a2d68d59",
            ),
            (
                r#"{"item9223372036854775807":"last","item9223372036854775806":"before","item1000000000000000000":"first"}"#,
                "a557c2188ada6acaf31ce82089b9fab633b7a850c18637e6305e3c02f996b199",
            ),
            (
                r#"{"a":"one\n\n"}"#,
                "2f5a1cb823142d1d781dc6224f7a98f1bea73e87772e3d61e9fa0ab505dd6251",
            ),
            (
                r#"{"a":"\n"}"#,
                "24df8dc232fbf5769530b23f8adc3aaec6cc14d3498493053fff4a300c7fdac0",
            ),
            (
                r#"{"a":"first\nsecond\u2028third\n"}"#,
                "050a854a04098286ad076b6ced4bb071e18b454944a44faede9ad1db90197816",
            ),
            (
                r#"{"strings":[".1_2","._12","2000-1-1 1:2:3","2000-1-1T1:2:3Z","2000-1-1T01:02:03.123456789123Z","2023-2-29","2000-1-1T1:2:3+24:60","12:60","12:59.2",":","?","-","a'b: x","a\tb"]}"#,
                "e77cec14324616227901a94e670b6380dccb46390019561c5b2257e1a2f0ca73",
            ),
        ] {
            assert_eq!(
                digest(input.as_bytes()).unwrap(),
                expected,
                "input: {input}"
            );
        }
    }
}
