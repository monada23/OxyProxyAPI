use super::*;
use futures_util::StreamExt;
impl XaiProvider {
    /// A replacement updater cancels its predecessor, matching the runtime's config lifecycle.
    pub fn start_version_updater(
        self: &Arc<Self>,
        previous: Option<&Self>,
        cancel: CancellationToken,
        proxy_url: Arc<str>,
    ) {
        if let Some(previous) = previous {
            if let Some(old) = previous
                .updater
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                old.cancel();
            }
            let version = previous
                .version
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            *self.version.write().unwrap_or_else(|e| e.into_inner()) = version;
        }
        let run = cancel.child_token();
        if let Some(old) = self
            .updater
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(run.clone())
        {
            old.cancel();
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(3 * 60 * 60));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {_=run.cancelled()=>break,_=timer.tick()=>{let Some(provider)=weak.upgrade()else{break;};if let Err(err)=provider.refresh_client_version("https://registry.npmjs.org/@xai-official/grok/latest",proxy_url.clone(),run.clone()).await{tracing::warn!(%err,"failed to refresh Grok CLI client version; keeping cached version");}}}
            }
        });
    }
    pub async fn refresh_client_version(
        &self,
        endpoint: &str,
        proxy_url: Arc<str>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("CLIProxyAPI"),
        );
        let request = PreparedRequest {
            method: Method::GET,
            url: url::Url::parse(endpoint)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: Bytes::new(),
            proxy_override: None,
        };
        let proxy = if proxy_url.is_empty() {
            ProxyConfig::Inherit
        } else if matches!(proxy_url.as_ref(), "none" | "direct") {
            ProxyConfig::Direct
        } else {
            ProxyConfig::Explicit(proxy_url)
        };
        let mut request = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            proxy,
            ConnectionPool::ProviderDefault,
            vec![],
        );
        request.timeout = Some(Duration::from_secs(10));
        let response = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(|e|error(StatusCode::BAD_GATEWAY,e.to_string()))?};
        if response.status != StatusCode::OK {
            return Err(error(
                StatusCode::BAD_GATEWAY,
                format!("npm registry returned HTTP {}", response.status),
            ));
        }
        let mut body = response.body.into_data_stream();
        let mut bytes = Vec::new();
        while bytes.len() < 1 << 20 {
            let next = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),next=body.next()=>next};
            let Some(next) = next else {
                break;
            };
            let chunk = next.map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
            let len = chunk.len().min((1 << 20) - bytes.len());
            bytes.extend_from_slice(&chunk[..len]);
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
        let version = value
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !acceptable(version) {
            return Err(error(
                StatusCode::BAD_GATEWAY,
                "unacceptable Grok CLI client version",
            ));
        }
        *self.version.write().unwrap_or_else(|e| e.into_inner()) = version.into();
        Ok(())
    }
}
fn acceptable(version: &str) -> bool {
    let mut values = [0u64; 3];
    let mut parts = version.split('.');
    for value in &mut values {
        let Some(part) = parts.next() else {
            return false;
        };
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        let Ok(number) = part.parse() else {
            return false;
        };
        *value = number;
    }
    parts.next().is_none() && values >= [1, 0, 13]
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_safe_stable_versions() {
        for version in ["1.0.13", "1.0.46", "2.0.0"] {
            assert!(acceptable(version));
        }
        for version in [
            "1.0.12",
            "1.0.50-alpha",
            "1.2",
            "1.2.3.4",
            "1.0.46\r\nx:evil",
        ] {
            assert!(!acceptable(version));
        }
    }
}
