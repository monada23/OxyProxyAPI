use serde::{
    de::{DeserializeSeed, MapAccess, Visitor},
    ser::{SerializeMap, Serializer},
    Deserializer,
};
use serde_json::{value::RawValue, Value};
use std::{collections::HashSet, fmt};

// Match antigravity_agent_envelope.go:227–238,262–336 at Go SHA 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
pub fn parse(raw: &[u8]) -> Result<Value, serde_json::Error> {
    let raw = deduplicate(serde_json::from_slice(raw)?, 0)?;
    serde_json::from_str(raw.get())
}

fn deduplicate(raw: Box<RawValue>, depth: u8) -> Result<Box<RawValue>, serde_json::Error> {
    if raw.get().as_bytes().first() != Some(&b'{') {
        return Ok(raw);
    }
    Object {
        depth,
        capacity: raw.get().len(),
    }
    .deserialize(&mut serde_json::Deserializer::from_str(raw.get()))
}

struct Object {
    depth: u8,
    capacity: usize,
}
impl<'de> DeserializeSeed<'de> for Object {
    type Value = Box<RawValue>;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        impl<'de> Visitor<'de> for Object {
            type Value = Box<RawValue>;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut input: A) -> Result<Self::Value, A::Error> {
                let mut output = Vec::with_capacity(self.capacity);
                let mut serializer = serde_json::Serializer::new(&mut output);
                let mut object = serializer
                    .serialize_map(None)
                    .map_err(serde::de::Error::custom)?;
                let mut seen = HashSet::new();
                while let Some((key, mut raw)) = input.next_entry::<String, Box<RawValue>>()? {
                    if seen.contains(&key) {
                        continue;
                    }
                    if self.depth < 3
                        && matches!(
                            key.as_str(),
                            "request"
                                | "labels"
                                | "metadata"
                                | "forkSource"
                                | "fork_source"
                                | "aicode"
                                | "entitlement"
                                | "toolConfig"
                                | "tool_config"
                                | "functionCallingConfig"
                                | "function_calling_config"
                                | "generationConfig"
                                | "generation_config"
                                | "thinkingConfig"
                                | "thinking_config"
                        )
                    {
                        raw = deduplicate(raw, self.depth + 1).map_err(serde::de::Error::custom)?;
                    }
                    object
                        .serialize_entry(&key, &raw)
                        .map_err(serde::de::Error::custom)?;
                    seen.insert(key);
                }
                object.end().map_err(serde::de::Error::custom)?;
                let output = String::from_utf8(output).map_err(serde::de::Error::custom)?;
                RawValue::from_string(output).map_err(serde::de::Error::custom)
            }
        }
        deserializer.deserialize_map(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn duplicate_containers_unicode_keys_and_exact_numbers_match_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/first-wins.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            assert_eq!(
                parse(case["input"].as_str().unwrap().as_bytes()).unwrap(),
                case["output"]
            );
        }
    }

    #[test]
    fn only_recognized_object_containers_are_deduplicated_through_depth_three() {
        let raw = r#"{"request":{"contents":[{"parts":[{"text":"first","text":"second"}]}],"other":{"text":"first","text":"second"},"toolConfig":[{"x":1,"x":2}],"metadata":{"labels":{"x":1,"x":2,"metadata":{"x":1,"x":2}},"labels":{}},"\u0063ontents":[]},"request":{},"\u03bb":1,"λ":2,"n":0.12345678901234567890123456789}"#;
        let deduped = deduplicate(serde_json::from_str(raw).unwrap(), 0).unwrap();
        assert_eq!(
            deduped.get(),
            r#"{"request":{"contents":[{"parts":[{"text":"first","text":"second"}]}],"other":{"text":"first","text":"second"},"toolConfig":[{"x":1,"x":2}],"metadata":{"labels":{"x":1,"metadata":{"x":1,"x":2}}}},"λ":1,"n":0.12345678901234567890123456789}"#
        );
        assert_eq!(
            parse(raw.as_bytes()).unwrap()["request"]["contents"][0]["parts"][0]["text"],
            "second"
        );
    }
}
