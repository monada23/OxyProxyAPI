use serde_json::Value;

pub const INVALID_TOOL_ARGUMENTS: &str =
    "Invalid apply_patch tool arguments received from upstream.";
#[derive(Default)]
pub struct PatchInput {
    phase: u8,
    key: String,
    escape: String,
    high_surrogate: Option<u16>,
    input: String,
    failed: bool,
    finished: bool,
}
impl PatchInput {
    pub fn push(&mut self, fragment: &str) -> Result<String, &'static str> {
        if self.failed || (self.finished && !fragment.is_empty()) {
            return Err(INVALID_TOOL_ARGUMENTS);
        }
        let start = self.input.len();
        for c in fragment.chars() {
            if self.consume(c).is_err() {
                self.failed = true;
                return Err(INVALID_TOOL_ARGUMENTS);
            }
        }
        Ok(self.input[start..].into())
    }
    fn consume(&mut self, c: char) -> Result<(), ()> {
        let space = matches!(c, ' ' | '\n' | '\r' | '\t');
        match self.phase {
            0 => {
                if !space {
                    if c != '{' {
                        return Err(());
                    }
                    self.phase = 1;
                }
            }
            1 => {
                if !space {
                    if c != '"' {
                        return Err(());
                    }
                    self.key.push(c);
                    self.phase = 2;
                }
            }
            2 => {
                self.key.push(c);
                if !self.escape.is_empty() {
                    self.escape.clear();
                } else if c == '\\' {
                    self.escape.push(c);
                } else if c == '"' {
                    if serde_json::from_str::<String>(&self.key).map_err(|_| ())? != "input" {
                        return Err(());
                    }
                    self.phase = 3;
                } else if c < ' ' {
                    return Err(());
                }
            }
            3 => {
                if !space {
                    if c != ':' {
                        return Err(());
                    }
                    self.phase = 4;
                }
            }
            4 => {
                if !space {
                    if c != '"' {
                        return Err(());
                    }
                    self.phase = 5;
                }
            }
            5 => {
                if !self.escape.is_empty() {
                    self.escape.push(c);
                    if self.escape.len() == 2 {
                        if self.high_surrogate.is_some() && c != 'u' {
                            return Err(());
                        }
                        match c {
                            'u' => return Ok(()),
                            '"' | '\\' | '/' => self.input.push(c),
                            'b' => self.input.push('\x08'),
                            'f' => self.input.push('\x0c'),
                            'n' => self.input.push('\n'),
                            'r' => self.input.push('\r'),
                            't' => self.input.push('\t'),
                            _ => return Err(()),
                        }
                        self.escape.clear();
                    } else {
                        if !c.is_ascii_hexdigit() {
                            return Err(());
                        }
                        if self.escape.len() < 6 {
                            return Ok(());
                        }
                        let code = u16::from_str_radix(&self.escape[2..], 16).map_err(|_| ())?;
                        self.escape.clear();
                        if let Some(high) = self.high_surrogate.take() {
                            if !(0xdc00..=0xdfff).contains(&code) {
                                return Err(());
                            }
                            self.input.push(
                                char::from_u32(
                                    0x10000
                                        + (((high as u32 - 0xd800) << 10) | (code as u32 - 0xdc00)),
                                )
                                .ok_or(())?,
                            );
                        } else if (0xd800..=0xdbff).contains(&code) {
                            self.high_surrogate = Some(code);
                        } else {
                            self.input.push(char::from_u32(code.into()).ok_or(())?);
                        }
                    }
                } else {
                    if self.high_surrogate.is_some() && c != '\\' {
                        return Err(());
                    }
                    match c {
                        '\\' => self.escape.push(c),
                        '"' => self.phase = 6,
                        c if c < ' ' => return Err(()),
                        _ => self.input.push(c),
                    }
                }
            }
            6 => {
                if !space {
                    if c != '}' {
                        return Err(());
                    }
                    self.phase = 7;
                }
            }
            7 => {
                if !space {
                    return Err(());
                }
            }
            _ => return Err(()),
        }
        Ok(())
    }
    pub fn finish(&mut self, arguments: &str) -> Result<(String, String), &'static str> {
        if self.failed {
            return Err(INVALID_TOOL_ARGUMENTS);
        }
        let mut snapshot = Self::default();
        snapshot.push(arguments)?;
        if snapshot.phase != 7
            || ((self.finished || self.phase == 7) && self.input != snapshot.input)
            || !snapshot.input.starts_with(&self.input)
        {
            self.failed = true;
            return Err(INVALID_TOOL_ARGUMENTS);
        }
        let tail = snapshot.input[self.input.len()..].to_owned();
        self.input = snapshot.input;
        self.finished = true;
        Ok((tail, self.input.clone()))
    }
    pub fn input(&self) -> &str {
        &self.input
    }
}
pub fn custom_input(arguments: &str) -> String {
    if let Ok(value) = serde_json::from_str::<Value>(arguments) {
        if let Some(input) = value.get("input") {
            return input
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| input.to_string());
        }
    }
    arguments.into()
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incremental_unicode_and_conflicting_snapshots() {
        let mut input = PatchInput::default();
        assert_eq!(input.push("{\"input\":\"a\\uD83D").unwrap(), "a");
        assert_eq!(input.push("\\uDE00\\n\"}").unwrap(), "😀\n");
        assert_eq!(input.finish("{\"input\":\"a😀\\n\"}").unwrap().1, "a😀\n");
        assert!(input.finish("{\"input\":\"changed\"}").is_err());
        for invalid in [
            "{}",
            "{\"input\":1}",
            "{\"input\":\"a\",\"input\":\"b\"}",
            "{\"input\":\"\\ud800\"}",
        ] {
            assert!(PatchInput::default().finish(invalid).is_err(), "{invalid}");
        }
    }
}
