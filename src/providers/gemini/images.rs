use super::failure;
use crate::core::ExecutionError;
use base64::Engine;
use serde_json::{Value, json};
use std::io::Write;

pub(super) fn imagen_request(input: &Value) -> Result<Value, ExecutionError> {
    let prompt = input
        .pointer("/contents/0/parts/0/text")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            input
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|messages| {
                    messages.iter().find_map(|m| {
                        m.get("content")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    })
                })
        })
        .or_else(|| {
            input
                .get("prompt")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            failure(
                http::StatusCode::BAD_REQUEST,
                "imagen: no prompt found in request",
            )
        })?;
    let mut out = json!({"instances":[{"prompt":prompt}],"parameters":{"sampleCount":1}});
    for key in ["sampleCount", "aspectRatio"] {
        if let Some(value) = input.get(key) {
            out["parameters"][key] = value.clone();
        }
    }
    if let Some(value) = input.get("negativePrompt") {
        out["instances"][0]["negativePrompt"] = value.clone();
    }
    Ok(out)
}
pub(super) fn imagen_response(input: &Value, model: &str) -> Value {
    let Some(predictions) = input.get("predictions").and_then(Value::as_array) else {
        return input.clone();
    };
    let parts=predictions.iter().filter_map(|p|p.get("bytesBase64Encoded").and_then(Value::as_str).filter(|s|!s.is_empty()).map(|data|json!({"inlineData":{"mimeType":p.get("mimeType").and_then(Value::as_str).filter(|s|!s.is_empty()).unwrap_or("image/png"),"data":data}}))).collect::<Vec<_>>();
    json!({"responseId":format!("imagen-{}",chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()),"modelVersion":model,"candidates":[{"content":{"role":"model","parts":parts},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":0,"candidatesTokenCount":0,"totalTokenCount":0}})
}

pub(super) fn aspect_ratio(model: &str, body: &mut Value) -> Result<(), ExecutionError> {
    if model != "gemini-2.5-flash-image-preview" {
        return Ok(());
    }
    let Some(ratio) = body
        .pointer("/generationConfig/imageConfig/aspectRatio")
        .and_then(Value::as_str)
    else {
        return Ok(());
    };
    let image = white_png(ratio)?;
    if let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) {
        let has_inline = contents.iter().any(|turn| {
            turn.get("parts")
                .and_then(Value::as_array)
                .is_some_and(|parts| parts.iter().any(|p| p.get("inlineData").is_some()))
        });
        if !has_inline {
            if let Some(parts) = contents
                .first_mut()
                .and_then(|turn| turn.get_mut("parts"))
                .and_then(Value::as_array_mut)
            {
                parts.insert(
                    0,
                    json!({"inlineData":{"mime_type":"image/png","data":image}}),
                );
                parts.insert(0,json!({"text":"Based on the following requirements, create an image within the uploaded picture. The new content *MUST* completely cover the entire area of the original picture, maintaining its exact proportions, and *NO* blank areas should appear."}));
                body["generationConfig"]["responseModalities"] = json!(["IMAGE", "TEXT"]);
            }
        }
    }
    if let Some(config) = body
        .get_mut("generationConfig")
        .and_then(Value::as_object_mut)
    {
        config.remove("imageConfig");
    }
    Ok(())
}
fn white_png(ratio: &str) -> Result<String, ExecutionError> {
    let (width, height): (u32, u32) = match ratio {
        "2:3" => (832, 1248),
        "3:2" => (1248, 832),
        "3:4" => (864, 1184),
        "4:3" => (1184, 864),
        "4:5" => (896, 1152),
        "5:4" => (1152, 896),
        "9:16" => (768, 1344),
        "16:9" => (1344, 768),
        "21:9" => (1536, 672),
        _ => (1024, 1024),
    };
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    let mut row = vec![255; 1 + width as usize * 3];
    row[0] = 0;
    for _ in 0..height {
        encoder
            .write_all(&row)
            .map_err(|e| failure(http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }
    let pixels = encoder
        .finish()
        .map_err(|e| failure(http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut header = Vec::with_capacity(13);
    header.extend_from_slice(&width.to_be_bytes());
    header.extend_from_slice(&height.to_be_bytes());
    header.extend_from_slice(&[8, 2, 0, 0, 0]);
    chunk(&mut png, b"IHDR", &header);
    chunk(&mut png, b"IDAT", &pixels);
    chunk(&mut png, b"IEND", &[]);
    Ok(base64::engine::general_purpose::STANDARD.encode(png))
}
fn chunk(output: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    output.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let start = output.len();
    output.extend_from_slice(kind);
    output.extend_from_slice(data);
    let mut crc = u32::MAX;
    for byte in &output[start..] {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0xedb88320 } else { 0 };
        }
    }
    output.extend_from_slice(&(!crc).to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn imagen_and_aspect_ratio_preserve_source_shapes() {
        assert!(imagen_request(&json!({})).is_err());
        assert_eq!(
            imagen_request(&json!({"contents":[{"parts":[{"text":"cat"}]}],"sampleCount":2}))
                .unwrap(),
            json!({"instances":[{"prompt":"cat"}],"parameters":{"sampleCount":2}})
        );
        let png = base64::engine::general_purpose::STANDARD
            .decode(white_png("16:9").unwrap())
            .unwrap();
        assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
        assert_eq!(u32::from_be_bytes(png[16..20].try_into().unwrap()), 1344);
        assert_eq!(u32::from_be_bytes(png[20..24].try_into().unwrap()), 768);
    }
}
