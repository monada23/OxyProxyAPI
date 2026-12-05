use super::*;
use futures_util::{StreamExt, stream};
use std::collections::BTreeSet;

fn redirect(uri: &str) -> bool {
    url::Url::parse(uri).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host_str() == Some("vertexaisearch.cloud.google.com")
            && url.port().is_none()
            && url.path().starts_with("/grounding-api-redirect/")
    })
}
impl AntigravityProvider {
    pub(super) async fn grounding(
        &self,
        value: &mut Value,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) {
        let path = if value
            .pointer("/response/candidates/0/groundingMetadata/groundingChunks")
            .is_some_and(Value::is_array)
        {
            "/response/candidates/0/groundingMetadata/groundingChunks"
        } else {
            "/candidates/0/groundingMetadata/groundingChunks"
        };
        let urls: BTreeSet<String> = value
            .pointer(path)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|chunk| chunk.pointer("/web/uri").and_then(Value::as_str))
            .map(str::trim)
            .filter(|uri| redirect(uri))
            .map(str::to_owned)
            .collect();
        let resolved: HashMap<String, String> = stream::iter(urls)
            .map(|original| async move {
                if token(credential).trim().is_empty() {
                    return None;
                }
                let key = (base_url(credential).to_owned(), original.clone());
                let cached = {
                    let mut cache = self
                        .grounding_urls
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    cache.get_mut(&key).map(|(used, url)| {
                        *used = Instant::now();
                        url.clone()
                    })
                };
                if let Some(url) = cached {
                    return Some((original, url));
                }
                let response = self
                    .control(
                        credential,
                        &format!("{}/v1internal:rewriteUri", base_url(credential)),
                        Method::POST,
                        json!({"originalUri":original}),
                        cancel,
                    )
                    .await
                    .ok()?;
                let target = response
                    .get("redirectUri")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|target| !target.is_empty())
                    .or_else(|| {
                        response
                            .get("redirect_uri")
                            .and_then(Value::as_str)
                            .map(str::trim)
                    })?;
                if !url::Url::parse(target)
                    .is_ok_and(|url| url.scheme() == "https" && url.host_str().is_some())
                {
                    return None;
                }
                let target = target.to_owned();
                let mut cache = self
                    .grounding_urls
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if cache.len() >= 1024 && !cache.contains_key(&key) {
                    if let Some(oldest) = cache
                        .iter()
                        .min_by_key(|(_, (at, _))| *at)
                        .map(|(key, _)| key.clone())
                    {
                        cache.remove(&oldest);
                    }
                }
                cache.insert(key, (Instant::now(), target.clone()));
                Some((original, target))
            })
            .buffer_unordered(4)
            .filter_map(|item| async move { item })
            .collect()
            .await;
        for chunk in value
            .pointer_mut(path)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(target) = chunk
                .pointer("/web/uri")
                .and_then(Value::as_str)
                .map(str::trim)
                .and_then(|uri| resolved.get(uri))
            {
                chunk["web"]["uri"] = json!(target);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grounding_redirect_boundary() {
        assert!(redirect(
            "https://vertexaisearch.cloud.google.com/grounding-api-redirect/test"
        ));
        for uri in [
            "http://vertexaisearch.cloud.google.com/grounding-api-redirect/test",
            "https://vertexaisearch.cloud.google.com.attacker.test/grounding-api-redirect/test",
            "https://vertexaisearch.cloud.google.com:444/grounding-api-redirect/test",
        ] {
            assert!(!redirect(uri));
        }
    }

    #[tokio::test]
    async fn grounding_rewrite_matches_pinned_go() {
        use axum::{Router, routing::post};
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/policy-grounding.json"
        ))
        .unwrap();
        for case in fixture["grounding"].as_array().unwrap() {
            let calls = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
            let recorded = calls.clone();
            let response = codec::encode(&case["response"]);
            let router = Router::new().route(
                "/v1internal:rewriteUri",
                post(move |request: http::Request<Body>| {
                    let calls = recorded.clone();
                    let response = response.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
                        calls.lock().await.push(json!({
                            "method":parts.method.as_str(), "path":parts.uri.path(),
                            "authorization":parts.headers["authorization"].to_str().unwrap(),
                            "user_agent":parts.headers["user-agent"].to_str().unwrap(),
                            "protocol":format!("{:?}", parts.version),
                            "body":serde_json::from_slice::<Value>(&body).unwrap(),
                        }));
                        response
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let provider = AntigravityProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(json!({})),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            );
            let mut credential = CredentialSnapshot::default();
            credential
                .attributes
                .insert("base_url".into(), format!("http://{address}"));
            credential.attributes.insert(
                "user_agent".into(),
                "antigravity/hub/2.37.0 custom google-api-nodejs-client/9.0".into(),
            );
            credential
                .metadata
                .insert("access_token".into(), json!("fixture-token"));
            let mut output = case["input"].clone();
            provider
                .grounding(&mut output, &credential, &CancellationToken::new())
                .await;
            assert_eq!(output, case["output"]);
            assert_eq!(json!(*calls.lock().await), case["calls"]);
            if output != case["input"] {
                let mut cached = case["input"].clone();
                provider
                    .grounding(&mut cached, &credential, &CancellationToken::new())
                    .await;
                assert_eq!(cached, output);
                assert_eq!(calls.lock().await.len(), 1);
            }
            server.abort();
        }
    }
}
