use super::*;

pub(super) fn model(value: &Value) -> &str {
    value
        .pointer("/session/model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .or_else(|| value.get("model").and_then(Value::as_str).map(str::trim))
        .unwrap_or("")
}
pub(super) async fn call(
    public: &PublicRequest,
    secret: Option<&crate::runtime::realtime::SecretAuthorization>,
) -> Result<(Bytes, HeaderValue, String), Response> {
    if public.body.len() > 16 << 20 {
        return Err(live_error(
            &public.path,
            StatusCode::PAYLOAD_TOO_LARGE,
            "Codex live request body too large",
        ));
    }
    let content_type = public
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json");
    let mut content_type = content_type.to_owned();
    let mut body = public.body.clone();
    if content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("multipart/form-data")
    {
        let boundary = multer::parse_boundary(&content_type).map_err(|_| {
            live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "Codex live multipart boundary is missing",
            )
        })?;
        let mut form = multer::Multipart::new(
            futures_util::stream::once(async move { Ok::<_, std::io::Error>(body) }),
            boundary,
        );
        let mut sdp = None;
        let mut session = None;
        while let Some(field) = form.next_field().await.map_err(|_| {
            live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "failed to parse Codex live multipart body",
            )
        })? {
            let name = field.name().unwrap_or("").to_owned();
            let bytes = field.bytes().await.map_err(|_| {
                live_error(
                    &public.path,
                    StatusCode::BAD_REQUEST,
                    "failed to read Codex live multipart field",
                )
            })?;
            match name.as_str() {
                "sdp" => {
                    sdp = Some(String::from_utf8(bytes.to_vec()).map_err(|_| {
                        live_error(
                            &public.path,
                            StatusCode::BAD_REQUEST,
                            "Invalid SDP encoding",
                        )
                    })?)
                }
                "session" => {
                    session = Some(serde_json::from_slice::<Value>(&bytes).map_err(|_| {
                        live_error(
                            &public.path,
                            StatusCode::BAD_REQUEST,
                            "Codex live session field must contain valid JSON",
                        )
                    })?)
                }
                _ => {}
            }
        }
        let sdp = sdp.ok_or_else(|| {
            live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "Codex live multipart body requires an sdp field",
            )
        })?;
        let mut value = json!({"sdp":sdp});
        if let Some(session) = session {
            value["session"] = session;
        }
        body = Bytes::from(value.to_string());
        content_type = "application/json".into();
    }
    let media_type = content_type.split(';').next().unwrap_or("").trim();
    let mut value = if media_type.eq_ignore_ascii_case("application/json") && !body.is_empty() {
        Some(serde_json::from_slice::<Value>(&body).map_err(|_| {
            live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "failed to decode Realtime call request",
            )
        })?)
    } else {
        None
    };
    if let Some(secret) = secret {
        if matches!(media_type, "application/sdp" | "text/plain") {
            value = Some(json!({"sdp":String::from_utf8_lossy(&body),"session":secret.session}));
            content_type = "application/json".into();
        } else if let Some(value) = value.as_mut().filter(|value| value.is_object()) {
            value["session"] = secret.session.clone();
        } else {
            return Err(live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "Realtime client secrets require an SDP or JSON call request",
            ));
        }
    }
    let selected = selection_model(
        secret
            .map(|secret| model(&secret.session))
            .unwrap_or_else(|| value.as_ref().map(model).unwrap_or("")),
    );
    if let Some(value) = &mut value {
        if !value.is_object() {
            return Err(live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "failed to decode Realtime call request",
            ));
        }
        if let Some(session) = value.get_mut("session") {
            if !session.is_object() {
                return Err(live_error(
                    &public.path,
                    StatusCode::BAD_REQUEST,
                    "failed to decode Realtime session",
                ));
            }
            session["model"] = json!(selected);
        } else if value.get("model").is_some() {
            value["model"] = json!(selected);
        }
        body = Bytes::from(value.to_string());
    }
    Ok((
        body,
        HeaderValue::from_str(&content_type).map_err(|_| {
            live_error(
                &public.path,
                StatusCode::BAD_REQUEST,
                "Invalid content type",
            )
        })?,
        selected,
    ))
}
pub(super) fn sdp(path: &str, body: &[u8], content_type: &str) -> Result<String, Response> {
    let kind = content_type.split(';').next().unwrap_or("").trim();
    let sdp = if matches!(kind, "application/sdp" | "text/plain") {
        std::str::from_utf8(body).ok().map(str::to_owned)
    } else {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|value| value["sdp"].as_str().map(str::to_owned))
    };
    sdp.filter(|sdp| !sdp.trim().is_empty()).ok_or_else(|| {
        live_error(
            path,
            StatusCode::BAD_REQUEST,
            "Codex live request requires an sdp field",
        )
    })
}
pub(super) fn replace_sdp(
    path: &str,
    body: &[u8],
    content_type: &str,
    sdp: String,
) -> Result<Bytes, Response> {
    if matches!(
        content_type.split(';').next().unwrap_or("").trim(),
        "application/sdp" | "text/plain"
    ) {
        return Ok(sdp.into());
    }
    let mut value: Value = serde_json::from_slice(body).map_err(|_| {
        live_error(
            path,
            StatusCode::BAD_REQUEST,
            "failed to decode Codex live request",
        )
    })?;
    if !value.is_object() {
        return Err(live_error(
            path,
            StatusCode::BAD_REQUEST,
            "failed to decode Codex live request",
        ));
    }
    value["sdp"] = json!(sdp);
    Ok(value.to_string().into())
}
pub(super) fn call_id(location: &str) -> Option<String> {
    let location = location.trim();
    if valid_id(location) {
        return Some(location.to_owned());
    }
    let parsed = url::Url::parse(location)
        .or_else(|_| url::Url::parse("http://localhost/").unwrap().join(location))
        .ok()?;
    if let Some((_, id)) = parsed.query_pairs().find(|(name, _)| name == "call_id") {
        let id = id.trim();
        if valid_id(id) {
            return Some(id.to_owned());
        }
    }
    let mut parts = parsed.path().trim_matches('/').rsplit('/');
    let id = parts.next()?;
    (valid_id(id) && matches!(parts.next(), Some("live" | "calls"))).then(|| id.to_owned())
}
pub(super) fn media_config(
    path: &str,
    config: &crate::config::Config,
) -> Result<Option<crate::runtime::realtime::media::MediaConfig>, Response> {
    let relay = config
        .get("codex.live-media-relay")
        .cloned()
        .unwrap_or(Value::Null);
    if relay["enabled"].as_bool() != Some(true) {
        return Ok(None);
    }
    let mut ice_servers = Vec::new();
    for server in relay["ice-servers"].as_array().into_iter().flatten() {
        let urls = server["urls"]
            .as_array()
            .map(|urls| {
                urls.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        ice_servers.push(webrtc::peer_connection::RTCIceServer {
            urls,
            username: server["username"].as_str().unwrap_or("").into(),
            credential: server["credential"].as_str().unwrap_or("").into(),
            ..Default::default()
        });
    }
    Ok(Some(crate::runtime::realtime::media::MediaConfig {
        udp_port_min: relay["udp-port-min"].as_u64().unwrap_or(0) as u16,
        udp_port_max: relay["udp-port-max"].as_u64().unwrap_or(0) as u16,
        public_ip: relay["public-ip"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::parse)
            .transpose()
            .map_err(|_| {
                live_error(
                    path,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Invalid live media public IP",
                )
            })?,
        disable_private_remote_ips: relay["disable-private-remote-ips"]
            .as_bool()
            .unwrap_or(false),
        ice_servers,
        ..Default::default()
    }))
}

#[cfg(test)]
mod tests {
    use super::call_id;

    #[test]
    fn pinned_call_location_shapes() {
        for (location, expected) in [
            ("/v1/live/rtc_1", Some("rtc_1")),
            ("/v1/realtime/calls/rtc_2", Some("rtc_2")),
            (
                "/v1/realtime?intent=quicksilver&call_id=rtc_3",
                Some("rtc_3"),
            ),
            (" https://api.openai.com/v1/live/rtc_4 ", Some("rtc_4")),
            ("rtc_5", Some("rtc_5")),
            ("/v1/other/rtc_6", None),
            ("/v1/live/invalid.id", None),
        ] {
            assert_eq!(call_id(location).as_deref(), expected, "{location}");
        }
    }
}
