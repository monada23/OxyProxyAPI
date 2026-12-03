use super::failure;
use crate::core::ExecutionError;
use bytes::Bytes;

const SEED: u64 = 0x4D659218E32A3268;
const P1: u64 = 11400714785074694791;
const P2: u64 = 14029467366897019727;
const P3: u64 = 1609587929392839161;
const P4: u64 = 9650029242287828579;
const P5: u64 = 2870177450012600261;
fn round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(P2))
        .rotate_left(31)
        .wrapping_mul(P1)
}
fn xxhash(input: &[u8]) -> u64 {
    let mut offset = 0;
    let mut hash;
    if input.len() >= 32 {
        let mut v = [
            SEED.wrapping_add(P1).wrapping_add(P2),
            SEED.wrapping_add(P2),
            SEED,
            SEED.wrapping_sub(P1),
        ];
        while offset + 32 <= input.len() {
            for (acc, chunk) in v.iter_mut().zip(input[offset..offset + 32].chunks_exact(8)) {
                *acc = round(*acc, u64::from_le_bytes(chunk.try_into().unwrap()));
            }
            offset += 32;
        }
        hash = v[0]
            .rotate_left(1)
            .wrapping_add(v[1].rotate_left(7))
            .wrapping_add(v[2].rotate_left(12))
            .wrapping_add(v[3].rotate_left(18));
        for value in v {
            hash = (hash ^ round(0, value)).wrapping_mul(P1).wrapping_add(P4);
        }
    } else {
        hash = SEED.wrapping_add(P5);
    }
    hash = hash.wrapping_add(input.len() as u64);
    while offset + 8 <= input.len() {
        hash ^= round(
            0,
            u64::from_le_bytes(input[offset..offset + 8].try_into().unwrap()),
        );
        hash = hash.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        offset += 8;
    }
    if offset + 4 <= input.len() {
        hash ^= u64::from(u32::from_le_bytes(
            input[offset..offset + 4].try_into().unwrap(),
        ))
        .wrapping_mul(P1);
        hash = hash.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        offset += 4;
    }
    for byte in &input[offset..] {
        hash ^= u64::from(*byte).wrapping_mul(P5);
        hash = hash.rotate_left(11).wrapping_mul(P1);
    }
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(P2);
    hash ^= hash >> 29;
    hash = hash.wrapping_mul(P3);
    hash ^ (hash >> 32)
}
struct Scanner<'a> {
    input: &'a [u8],
    pos: usize,
    edits: Vec<(usize, usize)>,
}
struct Member {
    start: usize,
    end: usize,
    before: Option<usize>,
    after: Option<usize>,
    excluded: bool,
}
impl Scanner<'_> {
    fn space(&mut self) {
        while self
            .input
            .get(self.pos)
            .is_some_and(u8::is_ascii_whitespace)
        {
            self.pos += 1;
        }
    }
    fn string(&mut self) -> (usize, usize) {
        let start = self.pos;
        self.pos += 1;
        while self.pos < self.input.len() {
            match self.input[self.pos] {
                b'\\' => self.pos += 2,
                b'"' => {
                    self.pos += 1;
                    break;
                }
                _ => self.pos += 1,
            }
        }
        (start, self.pos)
    }
    fn value(&mut self, collect: bool) {
        self.space();
        match self.input[self.pos] {
            b'{' => {
                self.pos += 1;
                self.space();
                if self.input[self.pos] == b'}' {
                    self.pos += 1;
                    return;
                }
                let mut members = Vec::new();
                let mut before = None;
                loop {
                    self.space();
                    let start = self.pos;
                    let (key_start, key_end) = self.string();
                    let key = &self.input[key_start..key_end];
                    self.space();
                    self.pos += 1;
                    self.space();
                    let excluded = collect
                        && matches!(
                            key,
                            b"\"max_tokens\"" | b"\"fallbacks\"" | b"\"fallback_credit_token\""
                        );
                    if collect && key == b"\"model\"" && self.input[self.pos] == b'"' {
                        let (start, end) = self.string();
                        if end > start + 2 {
                            self.edits.push((start + 1, end - 1));
                        }
                    } else {
                        self.value(collect && !excluded);
                    }
                    let end = self.pos;
                    self.space();
                    let after = if self.input[self.pos] == b',' {
                        let pos = self.pos;
                        self.pos += 1;
                        Some(pos)
                    } else {
                        None
                    };
                    members.push(Member {
                        start,
                        end,
                        before,
                        after,
                        excluded,
                    });
                    if after.is_none() {
                        self.pos += 1;
                        break;
                    }
                    before = after;
                }
                if collect {
                    let mut start = 0;
                    while start < members.len() {
                        if !members[start].excluded {
                            start += 1;
                            continue;
                        }
                        let mut end = start;
                        while end + 1 < members.len() && members[end + 1].excluded {
                            end += 1;
                        }
                        let range = if end + 1 < members.len() {
                            (members[start].start, members[end].after.unwrap() + 1)
                        } else if start > 0 && end > start {
                            (members[start].start, members[end].end)
                        } else if start > 0 {
                            (members[start].before.unwrap(), members[end].end)
                        } else {
                            (members[start].start, members[end].end)
                        };
                        self.edits.push(range);
                        start = end + 1;
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.space();
                if self.input[self.pos] == b']' {
                    self.pos += 1;
                    return;
                }
                loop {
                    self.value(collect);
                    self.space();
                    let done = self.input[self.pos] == b']';
                    self.pos += 1;
                    if done {
                        break;
                    }
                }
            }
            b'"' => {
                self.string();
            }
            _ => {
                while self.pos < self.input.len()
                    && !matches!(
                        self.input[self.pos],
                        b',' | b'}' | b']' | b' ' | b'\n' | b'\r' | b'\t'
                    )
                {
                    self.pos += 1;
                }
            }
        }
    }
}
pub fn sign(body: Bytes) -> Result<Bytes, ExecutionError> {
    let value: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|e| failure(http::StatusCode::BAD_REQUEST, e.to_string()))?;
    if !value
        .pointer("/system/0/text")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| s.starts_with("x-anthropic-billing-header:"))
    {
        return Ok(body);
    }
    let Some(offset) = body
        .windows(10)
        .position(|w| {
            w.starts_with(b"cch=") && w[9] == b';' && w[4..9].iter().all(u8::is_ascii_hexdigit)
        })
        .map(|i| i + 4)
    else {
        return Ok(body);
    };
    let mut unsigned = body.to_vec();
    unsigned[offset..offset + 5].copy_from_slice(b"00000");
    let mut scanner = Scanner {
        input: &unsigned,
        pos: 0,
        edits: Vec::new(),
    };
    scanner.value(true);
    scanner.edits.sort_unstable();
    let mut normalized = Vec::with_capacity(unsigned.len());
    let mut end = 0;
    for (start, next) in scanner.edits {
        if start < end {
            return Err(failure(
                http::StatusCode::BAD_REQUEST,
                "overlapping Claude CCH normalization edit",
            ));
        }
        normalized.extend_from_slice(&unsigned[end..start]);
        end = next;
    }
    normalized.extend_from_slice(&unsigned[end..]);
    let hash = format!("{:05x}", xxhash(&normalized) & 0xfffff);
    unsigned[offset..offset + 5].copy_from_slice(hash.as_bytes());
    Ok(Bytes::from(unsigned))
}
