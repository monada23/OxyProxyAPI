use super::*;

impl Credentials {
    pub async fn save_bytes_authoritative(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let _directory = self.directory_gate.read().await;
        validate_file_name(name)?;
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        let path = self.directory().join(name);
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(path.with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        if let Some(authority) = &self.authority {
            authority.save_auth_bytes(name, bytes).await?;
        } else {
            atomic_write(&path, bytes)?;
        }
        self.scan()?;
        drop(lock);
        Ok(())
    }

    pub async fn remove_management_authoritative(&self, name: &str) -> Result<()> {
        let _directory = self.directory_gate.read().await;
        validate_file_name(name)?;
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(self.directory().join(name).with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        self.remove_authoritative_locked(name).await?;
        drop(lock);
        Ok(())
    }

    /// Rechecks the source under the refresh/file locks before a management mutation.
    pub async fn mutate_authoritative<F>(
        &self,
        original: Arc<CredentialSnapshot>,
        mutation: F,
    ) -> Result<Arc<CredentialSnapshot>>
    where
        F: FnOnce(&mut Value) -> Result<()>,
    {
        let _directory = self.directory_gate.read().await;
        let path = self.source_path(&original)?;
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(original.id.clone())
            .or_default()
            .clone();
        let _guard = gate.lock().await;
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(path.with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        let bytes = std::fs::read(&path)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if original
            .attributes
            .get("source_sha256")
            .is_some_and(|expected| expected != &digest)
        {
            return Err(RuntimeError::StaleCredential);
        }
        let mut value: Value = serde_json::from_slice(&bytes)?;
        mutation(&mut value)?;
        self.save_authoritative_locked(&original.file_name, &value)
            .await?;
        drop(lock);
        self.snapshot()
            .iter()
            .find(|auth| auth.file_name == original.file_name)
            .cloned()
            .ok_or(RuntimeError::StaleCredential)
    }
}

/// Returns only a safe OAuth classification, never an upstream body or token.
pub(crate) fn terminal_renewal_code(
    provider: &str,
    status: u16,
    message: &str,
) -> Option<&'static str> {
    let message = message.to_ascii_lowercase();
    for code in [
        "refresh_outcome_unknown",
        "refresh_token_reused",
        "refresh_token_expired",
        "refresh_token_invalidated",
        "token_revoked",
        "invalid_client",
        "antigravity_terminal_oauth_grant",
    ] {
        if message.contains(code) {
            return Some(code);
        }
    }
    if message.contains("refresh token expired") {
        return Some("refresh_token_expired");
    }
    if (matches!(provider, "codex" | "antigravity") || status == 401)
        && message.contains("invalid_grant")
    {
        return Some("invalid_grant");
    }
    (status == 401).then_some("unauthorized")
}

pub(crate) fn sanitize_renewal_error(
    auth: &CredentialSnapshot,
    mut error: crate::core::ExecutionError,
) -> crate::core::ExecutionError {
    if let Some(code) = terminal_renewal_code(&auth.provider, error.status.as_u16(), &error.message)
    {
        error.message = format!("credential renewal failed: {code}").into();
        error.body =
            serde_json::to_vec(&serde_json::json!({"error":{"code":code,"message":error.message}}))
                .expect("safe renewal error")
                .into();
    }
    error
}

pub(crate) const LIFECYCLE_ATTRIBUTES: &[&str] = &[
    "inference_verified",
    "last_inference_verified_at",
    "renewal_verified",
    "last_renewal_verified_at",
    "requires_sign_in",
    "rejected_outer_grant",
    "rejected_siwc_grant",
    "refresh_error_code",
];

pub(crate) fn preserve_refresh_lifecycle(
    before: &CredentialSnapshot,
    published: &mut CredentialSnapshot,
) {
    let unchanged = same_grant(before, published);
    published.adopted_at = if unchanged { before.adopted_at } else { None };
    for &key in LIFECYCLE_ATTRIBUTES {
        published.attributes.remove(key);
        if unchanged && let Some(value) = before.attributes.get(key) {
            published.attributes.insert(key.into(), value.clone());
        }
    }
    if !unchanged
        && before
            .attributes
            .get("requires_sign_in")
            .is_some_and(|v| v == "true")
    {
        let mut rejected = false;
        for section in ["outer", "siwc"] {
            let key = format!("rejected_{section}_grant");
            if let Some(hash) = before.attributes.get(&key)
                && refresh_grant_hash(published, section).as_ref() == Some(hash)
            {
                published.attributes.insert(key, hash.clone());
                rejected = true;
            }
        }
        if rejected {
            published
                .attributes
                .insert("requires_sign_in".into(), "true".into());
            published
                .attributes
                .insert("renewal_verified".into(), "false".into());
            if let Some(code) = before.attributes.get("refresh_error_code") {
                published
                    .attributes
                    .insert("refresh_error_code".into(), code.clone());
            }
        }
    }
    if unchanged || published.attributes.contains_key("refresh_error_code") {
        published.renewal_error = before.renewal_error.clone();
    }
    published.refresh_outcome = None;
}

pub(crate) fn apply_refresh_lifecycle(
    before: &CredentialSnapshot,
    refreshed: &mut CredentialSnapshot,
    outcome: Option<crate::core::CredentialRefreshOutcome>,
) {
    let changed = !same_grant(before, refreshed);
    let upstream = outcome
        .as_ref()
        .map_or(before.metadata != refreshed.metadata, |outcome| {
            outcome.upstream
        });
    for &key in LIFECYCLE_ATTRIBUTES {
        if let Some(value) = before.attributes.get(key) {
            refreshed.attributes.insert(key.into(), value.clone());
        }
    }
    if !upstream && changed {
        for &key in LIFECYCLE_ATTRIBUTES {
            refreshed.attributes.remove(key);
        }
    }
    if upstream {
        refreshed
            .attributes
            .insert("renewal_verified".into(), "true".into());
        refreshed.attributes.insert(
            "last_renewal_verified_at".into(),
            chrono::Utc::now().to_rfc3339(),
        );
        if outcome.as_ref().is_none_or(|outcome| outcome.outer_renewed) {
            refreshed.attributes.remove("rejected_outer_grant");
        }
        if outcome.as_ref().is_none_or(|outcome| outcome.siwc_renewed) {
            refreshed.attributes.remove("rejected_siwc_grant");
        }
    }
    let mut terminal = false;
    if let Some(outcome) = outcome {
        for (section, rejection) in [
            ("outer", outcome.outer_rejection),
            ("siwc", outcome.siwc_rejection),
        ] {
            if let Some(code) = rejection {
                terminal = true;
                refreshed
                    .attributes
                    .insert("refresh_error_code".into(), code.to_string());
                if let Some(hash) = refresh_grant_hash(refreshed, section) {
                    refreshed
                        .attributes
                        .insert(format!("rejected_{section}_grant"), hash);
                }
            }
        }
    }
    let rejected = terminal || has_rejected_refresh_grant(refreshed);
    refreshed.adopted_at = if upstream || rejected || !changed {
        before.adopted_at
    } else {
        Some(chrono::Utc::now())
    };
    if !rejected && upstream {
        refreshed.attributes.remove("refresh_error_code");
    }
    refreshed
        .attributes
        .insert("requires_sign_in".into(), rejected.to_string());
    if rejected {
        refreshed
            .attributes
            .insert("renewal_verified".into(), "false".into());
        refreshed.attributes.remove("last_renewal_verified_at");
    }
    refreshed.renewal_error = if rejected {
        before.renewal_error.clone()
    } else {
        None
    };
    refreshed.refresh_outcome = None;
}

fn refresh_grant_hash(auth: &CredentialSnapshot, section: &str) -> Option<String> {
    let token = if section == "siwc" {
        auth.metadata
            .get("siwc")
            .and_then(|value| value.get("refresh_token"))
            .and_then(Value::as_str)
    } else {
        auth.metadata
            .get("refresh_token")
            .or_else(|| auth.metadata.get("refreshToken"))
            .and_then(Value::as_str)
            .or_else(|| auth.attributes.get("dca_token").map(String::as_str))
            .or_else(|| auth.metadata.get("dca_token").and_then(Value::as_str))
    }?;
    (!token.trim().is_empty()).then(|| format!("{:x}", Sha256::digest(token.trim().as_bytes())))
}

pub(crate) fn has_rejected_refresh_grant(auth: &CredentialSnapshot) -> bool {
    ["outer", "siwc"].iter().any(|section| {
        auth.attributes
            .get(&format!("rejected_{section}_grant"))
            .is_some_and(|hash| refresh_grant_hash(auth, section).as_ref() == Some(hash))
    })
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use crate::core::CredentialRefreshOutcome;
    use serde_json::json;

    #[test]
    fn partition_recovery_requires_renewing_each_rejected_grant() {
        let mut auth = CredentialSnapshot {
            id: "codex".into(), provider: "codex".into(),
            metadata: serde_json::from_value(json!({"refresh_token":"outer","siwc":{"refresh_token":"nested","client_id":"client"}})).unwrap(),
            ..Default::default()
        };
        auth.attributes
            .insert("inference_verified".into(), "true".into());
        auth.attributes.insert(
            "last_inference_verified_at".into(),
            "2026-01-01T00:00:00Z".into(),
        );
        let mut rejected = auth.clone();
        apply_refresh_lifecycle(
            &auth,
            &mut rejected,
            Some(CredentialRefreshOutcome {
                outer_rejection: Some("invalid_grant".into()),
                siwc_rejection: Some("invalid_grant".into()),
                ..Default::default()
            }),
        );
        let mut published = rejected.clone();
        published
            .metadata
            .insert("access_token".into(), json!("new-access"));
        published
            .metadata
            .insert("refresh_token".into(), json!("replacement-outer"));
        preserve_refresh_lifecycle(&rejected, &mut published);
        assert_eq!(published.attributes["requires_sign_in"], "true");
        assert_eq!(published.attributes["renewal_verified"], "false");
        assert_eq!(
            published.attributes["rejected_siwc_grant"],
            rejected.attributes["rejected_siwc_grant"]
        );
        let mut partial = rejected.clone();
        partial
            .metadata
            .insert("refresh_token".into(), json!("rotated"));
        apply_refresh_lifecycle(
            &rejected,
            &mut partial,
            Some(CredentialRefreshOutcome {
                upstream: true,
                outer_renewed: true,
                ..Default::default()
            }),
        );
        assert_eq!(partial.attributes["requires_sign_in"], "true");
        assert_eq!(partial.attributes["renewal_verified"], "false");
        assert_eq!(partial.attributes["inference_verified"], "true");
        let mut recovered = partial.clone();
        apply_refresh_lifecycle(
            &partial,
            &mut recovered,
            Some(CredentialRefreshOutcome {
                upstream: true,
                siwc_renewed: true,
                ..Default::default()
            }),
        );
        assert_eq!(recovered.attributes["requires_sign_in"], "false");
        assert_eq!(recovered.attributes["renewal_verified"], "true");
        assert_eq!(
            recovered.attributes["last_inference_verified_at"],
            "2026-01-01T00:00:00Z"
        );
        assert!(recovered.refresh_outcome.is_none());
    }

    #[test]
    fn disk_only_adoption_is_not_a_verified_renewal() {
        let mut auth = CredentialSnapshot {
            id: "codex".into(),
            provider: "codex".into(),
            ..Default::default()
        };
        auth.metadata.insert("refresh_token".into(), json!("old"));
        auth.attributes
            .insert("inference_verified".into(), "true".into());
        auth.attributes
            .insert("renewal_verified".into(), "true".into());
        let mut adopted = auth.clone();
        adopted
            .metadata
            .insert("refresh_token".into(), json!("disk-grant"));
        apply_refresh_lifecycle(&auth, &mut adopted, Some(Default::default()));
        assert!(!adopted.attributes.contains_key("inference_verified"));
        assert!(!adopted.attributes.contains_key("renewal_verified"));
        assert_eq!(adopted.attributes["requires_sign_in"], "false");
    }
}
