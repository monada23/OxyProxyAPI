//! Public media adapters for CLIProxyAPI revision 1c0d1cd5 (MIT).
use super::{
    inference::direct_json,
    request::{PublicRequest, read_request},
    state::PublicState,
};
use crate::{
    core::{
        ExecutionError, ExecutionRequest, ExecutionResponse,
        coordinator::{ControlAuthorization, ControlHttpRequest, ControlHttpTarget},
        execution::{ResponseTransform, ResponseTransformFuture},
        presentation::ResponsePresentation,
    },
    http::common::{error_body, filtered_upstream_headers},
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Path, State},
    response::Response,
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::stream;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    io,
    ops::Deref,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const IMAGE: &str = "gpt-image-2";
const VIDEO: &str = "grok-imagine-video";
const SPEECH: &str = "grok-tts";

struct MediaState {
    public: Arc<PublicState>,
    videos: Mutex<HashMap<String, VideoBinding>>,
}
impl Deref for MediaState {
    type Target = PublicState;
    fn deref(&self) -> &Self::Target {
        &self.public
    }
}
#[derive(Clone)]
struct VideoBinding {
    credential: Arc<str>,
    model: Arc<str>,
    expires: tokio::time::Instant,
}
impl MediaState {
    fn binding(&self, id: &str) -> Option<VideoBinding> {
        let mut videos = self.videos.lock().unwrap_or_else(|e| e.into_inner());
        let now = tokio::time::Instant::now();
        videos.retain(|_, binding| now <= binding.expires);
        videos.get(id).cloned()
    }
    fn bind(&self, id: &str, model: &str, response: &ExecutionResponse) {
        let Some(credential) = response
            .metadata
            .get("selected_auth_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        if id.trim().is_empty() {
            return;
        }
        let ttl = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get("video-result-auth-cache-ttl")
            .and_then(Value::as_str)
            .and_then(crate::runtime::cli::parse_duration)
            .filter(|n| *n > 0)
            .map(|n| Duration::from_nanos(n as u64))
            .unwrap_or(Duration::from_secs(3 * 3600));
        let now = tokio::time::Instant::now();
        let mut videos = self.videos.lock().unwrap_or_else(|e| e.into_inner());
        videos.retain(|_, binding| now <= binding.expires);
        videos.insert(
            id.trim().into(),
            VideoBinding {
                credential: credential.into(),
                model: model.into(),
                expires: now + ttl,
            },
        );
    }
}

pub fn routes(state: Arc<PublicState>) -> Router {
    let state = Arc::new(MediaState {
        public: state,
        videos: Mutex::new(HashMap::new()),
    });
    Router::new()
        .route("/v1/images/generations", post(images_generations))
        .route("/v1/images/edits", post(images_edits))
        .route("/v1/videos", post(xai_video_post))
        .route("/v1/videos/generations", post(xai_video_post))
        .route("/v1/videos/edits", post(xai_video_post))
        .route("/v1/videos/extensions", post(xai_video_post))
        .route("/v1/videos/{request_id}", get(xai_video_retrieve))
        .route("/v1/audio/speech", post(speech))
        .route("/v1/tts", post(speech))
        .route("/openai/v1/videos", post(openai_video_create))
        .route("/openai/v1/videos/{video_id}", get(openai_video_retrieve))
        .route(
            "/openai/v1/videos/{video_id}/content",
            get(openai_video_content),
        )
        .with_state(state)
}
struct FormPart {
    name: String,
    filename: Option<String>,
    content_type: String,
    bytes: Bytes,
}
async fn multipart_parts(body: Bytes, content_type: &str) -> Result<Vec<FormPart>, String> {
    let boundary = multer::parse_boundary(content_type).map_err(|e| e.to_string())?;
    let input = stream::once(async move { Ok::<_, io::Error>(body) });
    let mut multipart = multer::Multipart::new(input, boundary);
    let mut parts = Vec::new();
    while let Some(field) = multipart.next_field().await.map_err(|e| e.to_string())? {
        parts.push(FormPart {
            name: field.name().unwrap_or("").into(),
            filename: field.file_name().map(str::to_owned),
            content_type: field
                .content_type()
                .map(ToString::to_string)
                .unwrap_or_else(|| "application/octet-stream".into()),
            bytes: field.bytes().await.map_err(|e| e.to_string())?,
        });
    }
    Ok(parts)
}
fn form_json(parts: &[FormPart]) -> Value {
    let mut value = json!({});
    for part in parts.iter().filter(|p| p.filename.is_none()) {
        if value.get(&part.name).is_none() {
            value[&part.name] = json!(String::from_utf8_lossy(&part.bytes).trim());
        }
    }
    value
}
fn image_data_url(part: &FormPart) -> String {
    format!(
        "data:{};base64,{}",
        part.content_type,
        STANDARD.encode(&part.bytes)
    )
}
fn object(bytes: &[u8]) -> Result<Value, &'static str> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| "body must be valid JSON")?;
    if !value.is_object() {
        return Err("body must be a JSON object");
    }
    Ok(value)
}
fn base(model: &str) -> &str {
    model.rsplit('/').next().unwrap_or(model)
}
fn image_model(model: &str) -> bool {
    matches!(
        base(model).to_ascii_lowercase().as_str(),
        "gpt-image-1.5"
            | "gpt-image-2"
            | "gpt-image-2.5-flare"
            | "gpt-image-2.5-sunburst"
            | "gpt-image-2.5"
            | "gpt-image-2.6-flare"
            | "gpt-image-2.6-sunburst"
            | "gpt-image-2.6"
    )
}
fn xai_image(model: &str) -> bool {
    matches!(
        base(model).to_ascii_lowercase().as_str(),
        "grok-imagine-image" | "grok-imagine-image-quality" | "grok-imagine-image-2.0"
    )
}
fn xai_video(model: &str) -> bool {
    matches!(
        base(model).to_ascii_lowercase().as_str(),
        "grok-imagine-video"
            | "grok-imagine-video-1.5"
            | "grok-imagine-video-1.5-lite"
            | "grok-imagine-video-1.5-preview"
    )
}
fn canonical_video(model: &str) -> &'static str {
    match base(model).to_ascii_lowercase().as_str() {
        "grok-imagine-video-1.5" | "grok-imagine-video-1.5-preview" => "grok-imagine-video-1.5",
        "grok-imagine-video-1.5-lite" => "grok-imagine-video-1.5-lite",
        _ => VIDEO,
    }
}
fn route_video(model: &str) -> Arc<str> {
    let canonical = canonical_video(model);
    if let Some((prefix, _)) = model.rsplit_once('/') {
        if !matches!(
            prefix.to_ascii_lowercase().as_str(),
            "xai" | "x-ai" | "grok"
        ) {
            return format!("{prefix}/{canonical}").into();
        }
    }
    canonical.into()
}
async fn invalid(
    state: &PublicState,
    public: &PublicRequest,
    message: impl AsRef<str>,
) -> Response {
    direct_json(state, public, StatusCode::BAD_REQUEST, &json!({"error":{"message":format!("Invalid request: {}",message.as_ref()),"type":"invalid_request_error"}})).await
}
async fn images_generations(
    State(state): State<Arc<MediaState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    if state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get("disable-image-generation")
        .and_then(Value::as_str)
        == Some("all")
    {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    }
    let value = match object(&public.body) {
        Ok(v) => v,
        Err(e) => return invalid(&state, &public, e).await,
    };
    image_request(&state, public, value, Vec::new(), false).await
}
async fn images_edits(
    State(state): State<Arc<MediaState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    if state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get("disable-image-generation")
        .and_then(Value::as_str)
        == Some("all")
    {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    }
    let ct = public
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let (value, parts) = if ct.to_ascii_lowercase().starts_with("application/json") {
        (
            match object(&public.body) {
                Ok(v) => v,
                Err(e) => return invalid(&state, &public, e).await,
            },
            Vec::new(),
        )
    } else if ct.to_ascii_lowercase().starts_with("multipart/form-data") || ct.is_empty() {
        let parts = match multipart_parts(public.body.clone(), ct).await {
            Ok(v) => v,
            Err(e) => return invalid(&state, &public, e).await,
        };
        (form_json(&parts), parts)
    } else {
        return invalid(
            &state,
            &public,
            format!("unsupported Content-Type {:?}", ct.to_ascii_lowercase()),
        )
        .await;
    };
    image_request(&state, public, value, parts, true).await
}
fn references(value: &Value) -> Vec<String> {
    let mut refs = Vec::new();
    for item in value.get("image").into_iter().chain(
        value
            .get("images")
            .and_then(Value::as_array)
            .into_iter()
            .flatten(),
    ) {
        if let Some(url) = item
            .as_str()
            .or_else(|| item.pointer("/image_url/url").and_then(Value::as_str))
            .or_else(|| item.get("image_url").and_then(Value::as_str))
            .or_else(|| item.get("url").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            refs.push(url.into());
        }
    }
    refs
}
fn aspect(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1:1" | "square" => Some("1:1"),
        "16:9" | "landscape" => Some("16:9"),
        "9:16" | "portrait" => Some("9:16"),
        "9:20" => Some("9:20"),
        "20:9" => Some("20:9"),
        "4:3" => Some("4:3"),
        "3:4" => Some("3:4"),
        "3:2" => Some("3:2"),
        "2:3" => Some("2:3"),
        _ => None,
    }
}
async fn image_request(
    state: &Arc<MediaState>,
    public: PublicRequest,
    mut value: Value,
    parts: Vec<FormPart>,
    edit: bool,
) -> Response {
    let model = value
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(IMAGE)
        .to_owned();
    let configured = state
        .coordinator
        .registry
        .available(&public.scope, std::time::Instant::now())
        .iter()
        .any(|m| m.id.as_ref() == model && m.kind.as_ref() == "openai-image");
    if !image_model(&model) && !xai_image(&model) && !configured {
        return direct_json(state,&public,StatusCode::BAD_REQUEST,&json!({"error":{"message":format!("Model {model} is not supported on /v1/images/generations or /v1/images/edits. Use gpt-image-1.5, gpt-image-2, gpt-image-2.5-flare, gpt-image-2.5-sunburst, gpt-image-2.5, gpt-image-2.6-flare, gpt-image-2.6-sunburst, gpt-image-2.6, grok-imagine-image, grok-imagine-image-quality, grok-imagine-image-2.0, or a configured openai-compatibility image model."),"type":"invalid_request_error"}})).await;
    }
    let prompt = value
        .get("prompt")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if prompt.is_empty() {
        return invalid(state, &public, "prompt is required").await;
    }
    let mut refs = references(&value);
    let bracket = parts
        .iter()
        .any(|p| p.filename.is_some() && p.name == "image[]");
    refs.extend(
        parts
            .iter()
            .filter(|p| p.filename.is_some() && p.name == if bracket { "image[]" } else { "image" })
            .map(image_data_url),
    );
    if edit && refs.is_empty() && (xai_image(&model) || !parts.is_empty()) {
        return invalid(state, &public, "image is required").await;
    }
    let stream = value.get("stream").is_some_and(|v| {
        v.as_bool().unwrap_or_else(|| {
            v.as_str()
                .is_some_and(|s| matches!(s, "true" | "1" | "t" | "TRUE" | "True"))
        })
    });
    let mut projection = None;
    let route_model: Arc<str>;
    let payload;
    if xai_image(&model) {
        let canonical = base(&model).to_ascii_lowercase();
        let format = if value
            .get("response_format")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("url"))
        {
            "url"
        } else {
            "b64_json"
        };
        let size = value
            .get("size")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let size_aspect = match size.as_str() {
            "1024x1024" | "2048x2048" => Some("1:1"),
            "1792x1024" => Some("16:9"),
            "1024x1792" => Some("9:16"),
            "1536x1024" => Some("3:2"),
            "1024x1536" => Some("2:3"),
            _ => aspect(&size),
        };
        let ratio = size_aspect.or_else(|| {
            value
                .get("aspect_ratio")
                .and_then(Value::as_str)
                .and_then(aspect)
        });
        let resolution = value
            .get("resolution")
            .and_then(Value::as_str)
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .filter(|s| matches!(s.as_str(), "1k" | "2k"))
            .or_else(|| size.contains("2048").then(|| "2k".into()));
        let mut body = json!({"model":canonical,"prompt":prompt,"response_format":format});
        if let Some(ratio) = ratio.or((!edit).then_some("1:1")) {
            body["aspect_ratio"] = json!(ratio);
        }
        if let Some(resolution) = resolution.or_else(|| (!edit).then(|| "1k".into())) {
            body["resolution"] = json!(resolution);
        }
        if let Some(quality) = value
            .get("quality")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            body["quality"] = json!(quality);
        }
        if let Some(n) = value
            .get("n")
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
            .filter(|n| *n > 0)
        {
            body["n"] = json!(n);
        }
        let images: Vec<_> = refs
            .iter()
            .map(|url| json!({"type":"image_url","url":url}))
            .collect();
        if images.len() == 1 {
            body["image"] = images[0].clone();
        } else if !images.is_empty() {
            body["images"] = json!(images);
        }
        payload = Bytes::from(body.to_string());
        route_model = if matches!(
            model
                .rsplit_once('/')
                .map(|p| p.0.to_ascii_lowercase())
                .as_deref(),
            Some("xai" | "x-ai" | "grok")
        ) {
            canonical.into()
        } else {
            model.clone().into()
        };
        let as_url = format == "url";
        projection = Some(ResponseTransform::Captured(Arc::new(move |response| {
            Box::pin(image_response(response, as_url, stream, edit)) as ResponseTransformFuture
        })));
    } else {
        route_model = model.clone().into();
        payload = if parts.is_empty() {
            value["model"] = json!(model);
            if stream {
                value["stream"] = json!(true);
            } else {
                value.as_object_mut().unwrap().remove("stream");
            }
            Bytes::from(value.to_string())
        } else {
            public.body.clone()
        };
    }
    let mut execution = public.execution(
        route_model,
        payload,
        "openai-image",
        "openai",
        stream,
        "images",
    );
    // xAI synthesizes SSE from a non-streaming native response.
    if xai_image(&model) {
        execution.stream = false;
    }
    execute(state, &public, execution, &model, projection, stream, None).await
}
async fn image_response(
    response: ExecutionResponse,
    as_url: bool,
    stream: bool,
    edit: bool,
) -> Result<ExecutionResponse, ExecutionError> {
    let (mut response, value) = response_json(response).await?;
    let created = value
        .get("created")
        .and_then(Value::as_i64)
        .filter(|n| *n > 0)
        .unwrap_or_else(|| chrono::Utc::now().timestamp());
    let mut data = Vec::new();
    for image in value
        .get("data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let b64 = image
            .get("b64_json")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let url = image
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if b64.is_empty() && url.is_empty() {
            continue;
        }
        let mut item = if as_url {
            let mime = image
                .get("mime_type")
                .or_else(|| image.get("output_format"))
                .and_then(Value::as_str)
                .unwrap_or("png");
            let mime = match mime {
                "jpg" | "jpeg" | "image/jpeg" => "image/jpeg",
                "webp" | "image/webp" => "image/webp",
                _ => "image/png",
            };
            json!({"url":if url.is_empty() { format!("data:{mime};base64,{b64}") } else { url.into() }})
        } else if !b64.is_empty() {
            json!({"b64_json":b64})
        } else {
            json!({"url":url})
        };
        if let Some(prompt) = image
            .get("revised_prompt")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            item["revised_prompt"] = json!(prompt);
        }
        data.push(item);
    }
    if data.is_empty() {
        return Err(transform_error("upstream did not return image output"));
    }
    let mut out = json!({"created":created,"data":data});
    if let Some(usage) = value.get("usage").filter(|v| v.is_object()) {
        out["usage"] = usage.clone();
    }
    if stream {
        let event = if edit {
            "image_edit.completed"
        } else {
            "image_generation.completed"
        };
        let mut bytes = String::new();
        for mut item in data {
            item["type"] = json!(event);
            item.as_object_mut().unwrap().remove("revised_prompt");
            if let Some(usage) = value.get("usage").filter(|v| v.is_object()) {
                item["usage"] = usage.clone();
            }
            bytes.push_str(&format!("event: {event}\ndata: {item}\n\n"));
        }
        response.body = Body::from(bytes);
        response.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response
            .headers
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        response.headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    } else {
        response.body = Body::from(out.to_string());
    }
    Ok(response)
}
async fn xai_video_post(
    State(state): State<Arc<MediaState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let mut value = match object(&public.body) {
        Ok(v) => v,
        Err(e) => return invalid(&state, &public, e).await,
    };
    let requested = value
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(VIDEO)
        .to_owned();
    if !xai_video(&requested) {
        return direct_json(&state,&public,StatusCode::BAD_REQUEST,&json!({"error":{"message":format!("Model {requested} is not supported on /v1/videos/generations, /v1/videos/edits, or /v1/videos/extensions. Use {VIDEO}."),"type":"invalid_request_error"}})).await;
    }
    value["model"] = json!(canonical_video(&requested));
    let model = route_video(&requested);
    let execution = public.execution(
        model.clone(),
        Bytes::from(value.to_string()),
        "openai-video",
        "openai",
        false,
        "video",
    );
    let owner = state.clone();
    let projection = ResponseTransform::Captured(Arc::new(move |response| {
        let owner = owner.clone();
        let model = model.clone();
        Box::pin(async move {
            let (mut response, value) = response_json(response).await?;
            let id = value
                .get("request_id")
                .or_else(|| value.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("");
            owner.bind(id, &model, &response);
            response.body = Body::from(value.to_string());
            Ok(response)
        })
    }));
    execute(
        &state,
        &public,
        execution,
        &requested,
        Some(projection),
        false,
        None,
    )
    .await
}
async fn openai_video_create(
    State(state): State<Arc<MediaState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let ct = public
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let value = if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        match multipart_parts(public.body.clone(), ct).await {
            Ok(parts) => video_form(parts),
            Err(e) => {
                return video_failure(&state, &public, VIDEO, &format!("Invalid request: {e}"))
                    .await;
            }
        }
    } else if ct
        .to_ascii_lowercase()
        .starts_with("application/x-www-form-urlencoded")
    {
        video_form(
            url::form_urlencoded::parse(&public.body)
                .map(|(name, value)| FormPart {
                    name: name.into_owned(),
                    filename: None,
                    content_type: String::new(),
                    bytes: Bytes::from(value.into_owned()),
                })
                .collect(),
        )
    } else {
        match object(&public.body) {
            Ok(v) => v,
            Err(e) => {
                return video_failure(&state, &public, VIDEO, &format!("Invalid request: {e}"))
                    .await;
            }
        }
    };
    let requested = value
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(VIDEO)
        .to_owned();
    if !xai_video(&requested)
        && !(base(&requested) == "sora-2" || base(&requested).starts_with("sora-2-"))
    {
        return video_failure(
            &state,
            &public,
            &requested,
            &format!("Model {requested} is not supported on /openai/v1/videos. Use sora-2."),
        )
        .await;
    }
    let (payload, mut meta) = match video_payload(&value, &requested) {
        Ok(v) => v,
        Err(e) => {
            return video_failure(
                &state,
                &public,
                canonical_video(&requested),
                &format!("Invalid request: {e}"),
            )
            .await;
        }
    };
    let model = route_video(&requested);
    let execution = public.execution(
        model.clone(),
        Bytes::from(payload.to_string()),
        "openai-video",
        "openai",
        false,
        "video",
    );
    meta["created_at"] = json!(chrono::Utc::now().timestamp());
    let owner = state.clone();
    let projection = ResponseTransform::Captured(Arc::new(move |response| {
        let owner = owner.clone();
        let model = model.clone();
        let meta = meta.clone();
        Box::pin(async move {
            let (mut response, value) = response_json(response).await?;
            let id = value
                .get("request_id")
                .or_else(|| value.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| transform_error("xAI video response did not include request_id"))?;
            owner.bind(id, &model, &response);
            let mut out = meta;
            out["object"] = json!("video");
            out["id"] = json!(id);
            out["status"] = json!(status(&value).unwrap_or("queued"));
            out["progress"] = value.get("progress").cloned().unwrap_or(json!(0));
            response.body = Body::from(out.to_string());
            Ok(response)
        })
    }));
    execute(
        &state,
        &public,
        execution,
        &requested,
        Some(projection),
        false,
        None,
    )
    .await
}
fn video_form(parts: Vec<FormPart>) -> Value {
    let mut value = form_json(&parts);
    for (target, names) in [
        (
            "image_url",
            [
                "input_reference[image_url]",
                "input_reference.image_url",
                "image_url",
            ],
        ),
        (
            "file_id",
            [
                "input_reference[file_id]",
                "input_reference.file_id",
                "file_id",
            ],
        ),
    ] {
        if let Some(item) = names
            .iter()
            .find_map(|name| value.get(*name).and_then(Value::as_str))
            .map(str::to_owned)
        {
            if !value["input_reference"].is_object() {
                value["input_reference"] = json!({});
            }
            value["input_reference"][target] = json!(item);
        }
    }
    let mut refs = Vec::new();
    for part in parts.iter().filter(|p| {
        matches!(
            p.name.as_str(),
            "reference_image_urls" | "reference_image_urls[]"
        )
    }) {
        let raw = String::from_utf8_lossy(&part.bytes);
        let raw = raw.trim();
        if let Ok(Value::Array(array)) = serde_json::from_str::<Value>(raw) {
            refs.extend(array);
            continue;
        }
        let mut current = String::new();
        for item in raw.split(',') {
            let trimmed = item.trim();
            if trimmed.starts_with("http://")
                || trimmed.starts_with("https://")
                || trimmed.starts_with("data:")
            {
                if !current.is_empty() {
                    refs.push(json!(current));
                }
                current = trimmed.into();
            } else if !current.is_empty() {
                current.push(',');
                current.push_str(item);
            } else if !trimmed.is_empty() {
                refs.push(json!(trimmed));
            }
        }
        if !current.is_empty() {
            refs.push(json!(current.trim()));
        }
    }
    if !refs.is_empty() {
        value["reference_image_urls"] = json!(refs);
    }
    value
}
fn video_payload(value: &Value, requested: &str) -> Result<(Value, Value), String> {
    let prompt = value
        .get("prompt")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if prompt.is_empty() {
        return Err("prompt is required".into());
    }
    let seconds = value
        .get("seconds")
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "4".into())
        .trim()
        .parse::<i64>()
        .map_err(|_| "seconds must be an integer")?
        .clamp(1, 15);
    let size = value
        .get("size")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("720x1280");
    let ratio = match size {
        "720x1280" | "1024x1792" => "9:16",
        "1280x720" | "1792x1024" => "16:9",
        _ => return Err("size must be one of 720x1280, 1280x720, 1024x1792, or 1792x1024".into()),
    };
    let image = value
        .pointer("/input_reference/image_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let file = value
        .pointer("/input_reference/file_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if !file.is_empty() {
        return Err(if !image.is_empty(){"input_reference must provide exactly one of image_url or file_id"}else{"input_reference.file_id is not supported for xAI video generation; use input_reference.image_url"}.into());
    }
    let image = if !image.is_empty() {
        Some(image.to_owned())
    } else {
        references(value).into_iter().next().or_else(|| {
            value
                .get("image_url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
    };
    let refs = references(
        &json!({"images":value.get("reference_images").and_then(Value::as_array).into_iter().flatten().chain(value.get("reference_image_urls").and_then(Value::as_array).into_iter().flatten()).cloned().collect::<Vec<_>>()}),
    );
    if refs.len() > 7 {
        return Err("reference_images supports at most 7 images on xAI".into());
    }
    if image.is_some() && !refs.is_empty() {
        return Err("image and reference_images cannot be combined on xAI".into());
    }
    let ratio = value
        .get("aspect_ratio")
        .and_then(Value::as_str)
        .and_then(aspect)
        .filter(|s| !matches!(*s, "9:20" | "20:9"))
        .unwrap_or(ratio);
    let resolution = value
        .get("resolution")
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .filter(|s| matches!(s.as_str(), "480p" | "720p" | "1080p"))
        .unwrap_or_else(|| "720p".into());
    let mut payload = json!({"model":canonical_video(requested),"prompt":prompt,"duration":seconds,"aspect_ratio":ratio,"resolution":resolution});
    if let Some(image) = image {
        payload["image"] = json!({"url":image});
    }
    if !refs.is_empty() {
        payload["reference_images"] = json!(
            refs.iter()
                .map(|url| json!({"url":url}))
                .collect::<Vec<_>>()
        );
    }
    Ok((
        payload,
        json!({"model":canonical_video(requested),"prompt":prompt,"seconds":seconds.to_string(),"size":size}),
    ))
}
async fn video_failure(
    state: &PublicState,
    public: &PublicRequest,
    model: &str,
    message: &str,
) -> Response {
    direct_json(state,public,StatusCode::BAD_REQUEST,&json!({"object":"video","status":"failed","progress":0,"id":format!("video_{}",uuid::Uuid::new_v4().simple()),"model":model,"error":{"code":"invalid_request_error","message":message}})).await
}
fn status(value: &Value) -> Option<&'static str> {
    match value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "queued" | "pending" => Some("queued"),
        "in_progress" | "processing" | "running" => Some("in_progress"),
        "completed" | "done" | "succeeded" | "success" => Some("completed"),
        "failed" | "error" | "expired" | "cancelled" | "canceled" => Some("failed"),
        _ => None,
    }
}
fn retrieved(value: &Value, id: &str, model: &str) -> Value {
    let mut out = json!({"object":"video","id":id,"model":value.get("model").and_then(Value::as_str).filter(|s|!s.trim().is_empty()).unwrap_or(model)});
    for field in [
        "created_at",
        "completed_at",
        "expires_at",
        "prompt",
        "remixed_from_video_id",
        "size",
        "progress",
        "seconds",
    ] {
        if let Some(v) = value.get(field) {
            out[field] = v.clone();
        }
    }
    if let Some(s) = status(value) {
        out["status"] = json!(s);
    }
    if out.get("seconds").is_none() {
        if let Some(v) = value.pointer("/video/duration") {
            out["seconds"] = json!(
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
            );
        }
    }
    if let Some(url) = value
        .pointer("/video/url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out["video_url"] = json!(url);
    }
    if let Some(error) = value.get("error") {
        if out.get("status").is_none() {
            out["status"] = json!("failed");
        }
        if out.get("progress").is_none() {
            out["progress"] = json!(0);
        }
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .or_else(|| error.as_str())
            .unwrap_or("")
            .trim();
        if !message.is_empty() {
            out["error"] = json!({"code":value.get("code").or_else(||error.get("code")).and_then(Value::as_str).filter(|s|!s.trim().is_empty()).unwrap_or("video_generation_failed"),"message":message});
        }
    } else if let Some(code) = value
        .get("code")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        if out.get("status").is_none() {
            out["status"] = json!("failed");
        }
        if out.get("progress").is_none() {
            out["progress"] = json!(0);
        }
        out["error"] = json!({"code":code,"message":code});
    }
    out
}
async fn xai_video_retrieve(
    State(state): State<Arc<MediaState>>,
    Path(id): Path<String>,
    request: axum::extract::Request,
) -> Response {
    video_status(state, id, request, false).await
}
async fn openai_video_retrieve(
    State(state): State<Arc<MediaState>>,
    Path(id): Path<String>,
    request: axum::extract::Request,
) -> Response {
    video_status(state, id, request, true).await
}
fn poll_request(
    public: &PublicRequest,
    id: &str,
    model: Arc<str>,
    binding: Option<&VideoBinding>,
) -> ExecutionRequest {
    let mut request = public.execution(
        model,
        Bytes::from(json!({"request_id": id}).to_string()),
        "openai-video",
        "openai",
        false,
        "video",
    );
    request.original_payload = Bytes::new();
    if let Some(binding) = binding {
        request
            .metadata
            .insert("auth_id".into(), json!(binding.credential));
    }
    request
}
async fn video_status(
    state: Arc<MediaState>,
    id: String,
    request: axum::extract::Request,
    openai: bool,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let id = id.trim().to_owned();
    if id.is_empty() {
        return invalid(
            &state,
            &public,
            if openai {
                "video_id is required"
            } else {
                "request_id is required"
            },
        )
        .await;
    }
    let binding = state.binding(&id);
    let model = binding
        .as_ref()
        .map(|b| b.model.clone())
        .unwrap_or_else(|| VIDEO.into());
    let poll = poll_request(&public, &id, model.clone(), binding.as_ref());
    let owner = state.clone();
    let response_model = model.clone();
    let projection = ResponseTransform::Captured(Arc::new(move |response| {
        let owner = owner.clone();
        let id = id.clone();
        let model = response_model.clone();
        Box::pin(async move {
            if !response.status.is_success() {
                return status_error(response).await;
            }
            let (mut response, value) = response_json(response).await?;
            owner.bind(&id, &model, &response);
            response.body = Body::from(
                if openai {
                    retrieved(&value, &id, &model)
                } else {
                    value
                }
                .to_string(),
            );
            Ok(response)
        })
    }));
    execute(&state, &public, poll, &model, Some(projection), false, None).await
}
async fn openai_video_content(
    State(state): State<Arc<MediaState>>,
    Path(id): Path<String>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let id = id.trim();
    if id.is_empty() {
        return invalid(&state, &public, "video_id is required").await;
    }
    let variant = public
        .query
        .iter()
        .find(|(k, _)| k == "variant")
        .map(|(_, v)| v.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("video");
    if variant != "video" {
        return invalid(
            &state,
            &public,
            format!("variant {variant:?} is not available for xAI video downloads"),
        )
        .await;
    }
    let binding = state.binding(id);
    let model = binding
        .as_ref()
        .map(|b| b.model.clone())
        .unwrap_or_else(|| VIDEO.into());
    let mut context = (*public.context(
        model.clone(),
        public.path.clone(),
        "openai-video",
        "openai-video",
    ))
    .clone();
    context.request_capture = None;
    let response = match state
        .coordinator
        .execute_with_response_transform(
            poll_request(&public, id, model.clone(), binding.as_ref()),
            Arc::new(context),
            CancellationToken::new(),
            ResponseTransform::Captured(Arc::new(|response| {
                Box::pin(async move {
                    if response.status.is_success() {
                        Ok(response)
                    } else {
                        status_error(response).await
                    }
                })
            })),
            Some(public.authority.clone()),
        )
        .await
    {
        Ok(v) => v,
        Err(e) => return super::errors::execution_error(&e, "openai"),
    };
    state.bind(id, &model, &response);
    let selected = response
        .metadata
        .get("selected_auth_id")
        .and_then(Value::as_str)
        .map(Arc::from);
    let metadata = match response_json(response).await {
        Ok((_, v)) => v,
        Err(e) => return super::errors::execution_error(&e, "openai"),
    };
    let url = match metadata
        .pointer("/video/url")
        .and_then(Value::as_str)
        .map(str::trim)
    {
        Some(raw) if !raw.is_empty() => match url::Url::parse(raw) {
            Ok(url) if matches!(url.scheme(), "http" | "https") && url.host_str().is_some() => url,
            _ => {
                return super::errors::execution_error(
                    &transform_error("xAI video response included invalid video.url"),
                    "openai",
                );
            }
        },
        _ => {
            return super::errors::execution_error(
                &transform_error("xAI video response did not include video.url"),
                "openai",
            );
        }
    };
    let projection = ResponseTransform::Captured(Arc::new(|mut response| {
        Box::pin(async move {
            if !response.status.is_success() {
                return status_error(response).await;
            }
            let mut headers = HeaderMap::new();
            for name in [
                header::CONTENT_TYPE,
                header::CONTENT_LENGTH,
                header::CONTENT_DISPOSITION,
                header::CACHE_CONTROL,
                header::ETAG,
                header::LAST_MODIFIED,
            ] {
                if let Some(v) = response.headers.get(&name) {
                    headers.insert(name, v.clone());
                }
            }
            headers
                .entry(header::CONTENT_TYPE)
                .or_insert(HeaderValue::from_static("application/octet-stream"));
            response.headers = headers;
            Ok(response)
        })
    }));
    let mut headers = HeaderMap::new();
    if public.home.is_some() {
        let authorization =
            match HeaderValue::from_str(&format!("Bearer {}", public.access.principal)) {
                Ok(value) => value,
                Err(_) => {
                    return super::errors::execution_error(
                        &transform_error("Invalid Home access credential"),
                        "openai",
                    );
                }
            };
        headers.insert(header::AUTHORIZATION, authorization);
    }
    let download = ControlHttpRequest {
        method: Method::GET,
        target: ControlHttpTarget::Absolute(url),
        headers,
        body: Bytes::new(),
        proxy_override: None,
        pinned_credential: selected,
        authorization: ControlAuthorization::None,
        projection: Some(projection),
    };
    match state
        .coordinator
        .control_http_request(
            download,
            public.context(model, public.path.clone(), "openai-video", "openai-video"),
            CancellationToken::new(),
            public.authority.clone(),
        )
        .await
    {
        Ok(v) => to_http(v, Some("application/octet-stream")),
        Err(e) => super::errors::execution_error(&e, "openai"),
    }
}
async fn speech(State(state): State<Arc<MediaState>>, request: axum::extract::Request) -> Response {
    let public = match read_request(&state.public, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let error = if public.body.len() > 1 << 20 {
        Some("request body is larger than 1MB")
    } else {
        None
    };
    if let Some(error) = error {
        return speech_error(&state, &public, error).await;
    }
    let value = match object(&public.body) {
        Ok(v) => v,
        Err(_) => return speech_error(&state, &public, "body must be valid JSON").await,
    };
    let requested = value
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let lower = requested.to_ascii_lowercase();
    let mut model = requested;
    for prefix in ["xai/", "x-ai/", "grok/"] {
        if lower.starts_with(prefix) {
            model = requested[prefix.len()..].trim();
            break;
        }
    }
    if model.ends_with(')') {
        if let Some((stem, _)) = model.rsplit_once('(') {
            model = stem.trim();
        }
    }
    let model = match model.to_ascii_lowercase().as_str() {
        "" | "tts-1" | "tts-1-hd" | "gpt-4o-mini-tts" | "grok-tts" => SPEECH,
        "grok-voice-tts-1.0" => "grok-voice-tts-1.0",
        _ => {
            return speech_error(
                &state,
                &public,
                &format!("Model {requested} is not supported on /v1/audio/speech. Use {SPEECH}."),
            )
            .await;
        }
    };
    let text = value
        .get("input")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| value.get("text").and_then(Value::as_str).map(str::trim))
        .unwrap_or("");
    if text.is_empty() {
        return speech_error(&state, &public, "input is required").await;
    }
    if text.chars().count() > 60000 {
        return speech_error(&state, &public, "input is longer than 60000 characters").await;
    }
    let voice = value
        .get("voice")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| value.get("voice_id").and_then(Value::as_str))
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let voice = match voice.as_str() {
        "" => "eve",
        "alloy" => "ara",
        "ash" => "orion",
        "ballad" => "luna",
        "coral" => "celeste",
        "echo" => "rex",
        "fable" => "sal",
        "onyx" => "leo",
        "nova" => "eve",
        "sage" => "iris",
        "shimmer" => "aurora",
        "verse" => "lumen",
        v => v,
    };
    let format = value
        .get("response_format")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let mut rate = 24000.0;
    let format = if !format.is_empty() {
        format
    } else if let Some(output) = value.get("output_format") {
        if !output.is_object() {
            return speech_error(&state, &public, "output_format must be an object").await;
        }
        rate = output
            .get("sample_rate")
            .and_then(Value::as_f64)
            .filter(|n| *n > 0.0)
            .unwrap_or(rate);
        output
            .get("codec")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    } else {
        "mp3".into()
    };
    let mime = match format.as_str() {
        "" | "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "pcm" => "audio/pcm",
        _ => {
            return speech_error(&state, &public, "response_format must be mp3, wav, or pcm").await;
        }
    };
    let mut payload = json!({"text":text,"voice_id":voice,"language":value.get("language").and_then(Value::as_str).map(str::trim).filter(|s|!s.is_empty()).unwrap_or("auto")});
    if matches!(format.as_str(), "wav" | "pcm") {
        payload["output_format"] = json!({"codec":format,"sample_rate":rate as i64});
    }
    if let Some(speed) = value
        .get("speed")
        .and_then(Value::as_f64)
        .filter(|v| *v > 0.0)
    {
        payload["speed"] = json!(speed);
    }
    let projection = ResponseTransform::Captured(Arc::new(move |mut response| {
        Box::pin(async move {
            let ct = response
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if matches!(
                ct.as_str(),
                "" | "application/json" | "application/octet-stream" | "text/plain"
            ) {
                response
                    .headers
                    .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            }
            response.headers.remove(header::CONTENT_LENGTH);
            Ok(response)
        })
    }));
    execute(
        &state,
        &public,
        public.execution(
            model,
            Bytes::from(payload.to_string()),
            "openai-speech",
            "openai-speech",
            false,
            "audio",
        ),
        model,
        Some(projection),
        false,
        Some(mime),
    )
    .await
}
async fn speech_error(state: &PublicState, public: &PublicRequest, message: &str) -> Response {
    direct_json(
        state,
        public,
        StatusCode::BAD_REQUEST,
        &json!({"error":{"message":message,"type":"invalid_request_error"}}),
    )
    .await
}
async fn execute(
    state: &MediaState,
    public: &PublicRequest,
    execution: ExecutionRequest,
    requested: &str,
    projection: Option<ResponseTransform>,
    sse: bool,
    content_type: Option<&str>,
) -> Response {
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let interval = if execution.operation.as_ref() == "audio" {
        0
    } else {
        config
            .get(if sse {
                "streaming.keepalive-seconds"
            } else {
                "nonstream-keepalive-interval"
            })
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let before_first_token = execution.operation.as_ref() != "audio"
        && (!sse
            || config
                .get("streaming.send-keepalive-before-ft")
                .and_then(Value::as_bool)
                == Some(true));
    let context = public.context(
        requested,
        public.path.clone(),
        execution.source_format.clone(),
        execution.response_format.clone(),
    );
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(content_type.unwrap_or(if sse {
            "text/event-stream"
        } else {
            "application/json"
        }))
        .unwrap(),
    );
    let presentation = ResponsePresentation {
        interval: Duration::from_secs(interval),
        before_first_token,
        heartbeat: Bytes::from_static(if sse { b": keep-alive\n\n" } else { b"\n" }),
        headers,
        error_response: media_error_response,
        error_frame: media_error_frame,
    };
    match state
        .coordinator
        .execute_with_response_presentation(
            execution,
            context,
            CancellationToken::new(),
            projection,
            presentation,
            Some(public.authority.clone()),
        )
        .await
    {
        Ok(v) => to_http(v, content_type),
        Err(e) => super::errors::execution_error(&e, "openai"),
    }
}
fn media_error_response(error: &ExecutionError) -> ExecutionResponse {
    let text = std::str::from_utf8(&error.body)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&error.message);
    let mut headers = filtered_upstream_headers(&error.headers);
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    ExecutionResponse {
        status: error.status,
        headers,
        body: Body::from(error_body(error.status, text, false).to_string()),
        incomplete: false,
        metadata: BTreeMap::new(),
    }
}
fn media_error_frame(error: &ExecutionError) -> Bytes {
    Bytes::from(format!(
        "event: error\ndata: {}\n\n",
        error_body(error.status, &error.message, false)
    ))
}
fn to_http(response: ExecutionResponse, fallback: Option<&str>) -> Response {
    let mut out = Response::new(response.body);
    *out.status_mut() = response.status;
    *out.headers_mut() = filtered_upstream_headers(&response.headers);
    if let Some(fallback) = fallback {
        out.headers_mut()
            .entry(header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_str(fallback).unwrap());
    }
    out
}
async fn response_json(
    mut response: ExecutionResponse,
) -> Result<(ExecutionResponse, Value), ExecutionError> {
    let bytes = to_bytes(
        std::mem::replace(&mut response.body, Body::empty()),
        usize::MAX,
    )
    .await
    .map_err(|e| transform_error(e.to_string()))?;
    let value = serde_json::from_slice(&bytes)
        .map_err(|e| transform_error(format!("invalid upstream media response: {e}")))?;
    response.headers.remove(header::CONTENT_LENGTH);
    response.headers.remove(header::CONTENT_ENCODING);
    response.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    Ok((response, value))
}
async fn status_error(response: ExecutionResponse) -> Result<ExecutionResponse, ExecutionError> {
    let status = response.status;
    let headers = response.headers;
    let bytes = to_bytes(response.body, usize::MAX)
        .await
        .map_err(|e| transform_error(e.to_string()))?;
    let mut error = transform_error(String::from_utf8_lossy(&bytes).to_string());
    error.status = status;
    error.headers = headers;
    error.body = bytes;
    Err(error)
}
fn transform_error(message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status: StatusCode::BAD_GATEWAY,
        message: message.clone().into_boxed_str(),
        body: Bytes::from(message),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: false,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: true,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
