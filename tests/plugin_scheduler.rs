use oxyproxy_api::{
    core::{RequestContext, ScopeSnapshot},
    plugin::{NativePlugin, PluginError, adapters::PluginAdapter, scheduler::*},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

type Observations = Arc<Mutex<Vec<(String, Value, Option<uuid::Uuid>)>>>;

struct Fixture {
    _directory: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    events: tokio::sync::mpsc::UnboundedReceiver<Value>,
    gate: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
}

impl Fixture {
    async fn new(
        id: &str,
        caps: Value,
        schema: u32,
        observations: Observations,
        cancel: Option<CancellationToken>,
    ) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory
            .path()
            .join(format!("scheduler.{}", std::env::consts::DLL_EXTENSION));
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/plugin/scheduler.c");
        let mut compiler = Command::new(std::env::var_os("CC").unwrap_or_else(|| {
            if cfg!(target_env = "msvc") {
                "cl".into()
            } else {
                "cc".into()
            }
        }));
        compiler.current_dir(directory.path());
        if cfg!(target_env = "msvc") {
            compiler
                .args(["/nologo", "/LD"])
                .arg(&source)
                .arg(format!("/Fe{}", path.display()));
        } else {
            compiler
                .args(if cfg!(target_os = "macos") {
                    &["-dynamiclib", "-fPIC", "-pthread"][..]
                } else if cfg!(windows) {
                    &["-shared"][..]
                } else {
                    &["-shared", "-fPIC", "-pthread"][..]
                })
                .arg(&source)
                .arg("-o")
                .arg(&path);
        }
        let output = compiler.output().unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let (send, events) = tokio::sync::mpsc::unbounded_channel();
        let gate = Arc::new(Mutex::new(None::<std::sync::mpsc::Receiver<()>>));
        let callback_gate = gate.clone();
        let native = NativePlugin::load(
            id,
            &path,
            Arc::new(move |context, method, request| {
                assert_eq!(method, "host.log");
                let request: Value = serde_json::from_slice(request).unwrap();
                observations.lock().unwrap().push((
                    context.plugin_id.to_string(),
                    request.clone(),
                    context.request_context.as_ref().map(|c| c.request_id),
                ));
                let _ = send.send(request.clone());
                if request.get("phase").is_some() {
                    let gate = callback_gate.lock().unwrap().take();
                    if let Some(gate) = gate {
                        let _ = gate.recv();
                    }
                }
                if request.get("Candidates").is_some() {
                    if let Some(cancel) = &cancel {
                        cancel.cancel();
                    }
                }
                Ok(br#"{"ok":true,"result":null}"#.to_vec())
            }),
        )
        .unwrap();
        native.rpc::<Value>(CancellationToken::new(), "fixture.registration", &json!({"ok":true,"result":{
            "schema_version":schema,"metadata":{"name":id,"version":"fixture","author":"fixture","githubrepository":"https://example.invalid/fixture"},"capabilities":caps
        }})).await.unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        Self {
            _directory: directory,
            adapter,
            events,
            gate,
        }
    }

    async fn respond(&self, method: &str, response: Value) {
        self.adapter
            .native
            .rpc::<Value>(
                CancellationToken::new(),
                method,
                &json!({"ok":true,"result":response}),
            )
            .await
            .unwrap();
    }
}

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("trace"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("model"),
        route: Arc::from("/v1/responses"),
        source_format: Arc::from("openai-response"),
        target_format: Arc::from("codex"),
        session_id: None,
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}

fn request() -> SchedulerPickRequest {
    SchedulerPickRequest {
        provider: "codex".into(),
        providers: vec!["codex".into(), "other".into()],
        model: "model".into(),
        stream: true,
        options: SchedulerOptions {
            headers: BTreeMap::from([("X-Multi".into(), vec!["one".into(), "two".into()])]),
            metadata: BTreeMap::from([("safe".into(), json!({"nested":[1,2]}))]),
        },
        candidates: [("low", -1), ("high", 10), ("middle", 4)]
            .into_iter()
            .map(|(id, priority)| SchedulerAuthCandidate {
                id: id.into(),
                provider: "codex".into(),
                priority,
                status: "active".into(),
                attributes: BTreeMap::from([("route".into(), "safe-route".into())]),
                metadata: BTreeMap::from([("safe".into(), json!(true))]),
            })
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_priority_chain_safe_projection_and_accumulated_exclusions() {
    let observed = Observations::default();
    // Names deliberately oppose lexical order: the host must preserve the supplied order.
    let first = Fixture::new(
        "z-first",
        json!({"scheduler":true}),
        10,
        observed.clone(),
        None,
    )
    .await;
    let second = Fixture::new(
        "a-second",
        json!({"scheduler":true}),
        10,
        observed.clone(),
        None,
    )
    .await;
    let host = PluginSchedulers::new(Arc::from([first.adapter.clone(), second.adapter.clone()]));
    assert!(host.has_scheduler());
    assert!(!host.wants_across_priorities());
    assert!(host.wants_all_priority_candidates());
    assert!(!host.has_continuity());
    first
        .respond(
            "fixture.pick",
            json!({"handled":false,"exclude_candidates":[" high ","high","", "ghost"]}),
        )
        .await;
    second.respond("fixture.pick", json!({"handled":true,"auth_id":" middle ","exclude_candidates":["low"],"reject_http_status":503,"reject_body":{"unused":true}})).await;
    let input = request();
    let context = context();
    let result = host
        .pick(&input, Some(context.clone()), CancellationToken::new())
        .await
        .unwrap();
    assert!(result.handled);
    assert_eq!(result.auth_id, "middle");
    assert!(result.exclude_candidates.is_empty());
    assert_eq!(result.reject_http_status, 0);
    assert_eq!(result.reject_body, None);
    {
        let observations = observed.lock().unwrap();
        assert_eq!(
            observations
                .iter()
                .map(|o| o.0.as_str())
                .collect::<Vec<_>>(),
            ["z-first", "a-second"]
        );
        for (index, (_, value, bound)) in observations.iter().enumerate() {
            assert_eq!(*bound, Some(context.request_id));
            assert_eq!(
                value["Plugin"]["Name"],
                if index == 0 { "z-first" } else { "a-second" }
            );
            assert_eq!(value["Providers"], json!(["codex", "other"]));
            assert_eq!(
                value["Options"]["Headers"]["X-Multi"],
                json!(["one", "two"])
            );
            assert_eq!(
                value["Options"]["Metadata"]["safe"],
                json!({"nested":[1,2]})
            );
            assert_eq!(value["Candidates"].as_array().unwrap().len(), 1);
            let candidate = &value["Candidates"][0];
            assert_eq!(candidate["ID"], if index == 0 { "high" } else { "middle" });
            assert_eq!(candidate.as_object().unwrap().len(), 6);
            assert_eq!(candidate["Attributes"], json!({"route":"safe-route"}));
            assert_eq!(candidate["Metadata"], json!({"safe":true}));
            assert!(candidate.get("StorageJSON").is_none());
            assert!(candidate.get("Credential").is_none());
        }
    }
    assert_eq!(input.candidates.len(), 3);
    observed.lock().unwrap().clear();
    second.respond("fixture.pick", json!({"Handled":true,"DelegateBuiltin":" fill-first ","ExcludeCandidates":["middle"," high "," middle "]})).await;
    let result = host
        .pick(&input, None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.delegate_builtin, "fill-first");
    assert_eq!(result.exclude_candidates, ["high", "ghost", "middle"]);
    second
        .respond(
            "fixture.pick",
            json!({"Handled":false,"ExcludeCandidates":["middle","low"]}),
        )
        .await;
    let result = host
        .pick(&input, None, CancellationToken::new())
        .await
        .unwrap();
    assert!(!result.handled);
    assert_eq!(
        result.exclude_candidates,
        ["high", "ghost", "middle", "low"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_pick_continues_and_across_priority_opt_in_is_per_plugin() {
    let observed = Observations::default();
    let first = Fixture::new(
        "first",
        json!({"scheduler":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let second = Fixture::new(
        "second",
        json!({"scheduler":true,"scheduler_across_priorities":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let host = PluginSchedulers::new(Arc::from([first.adapter.clone(), second.adapter.clone()]));
    assert!(host.wants_across_priorities());
    second
        .respond(
            "fixture.pick",
            json!({"Handled":true,"AuthID":"low", "auth_id":"high"}),
        )
        .await;
    for invalid in [
        json!({"handled":true,"auth_id":"low"}),
        json!({"handled":true,"auth_id":"missing"}),
        json!({"handled":true,"delegate_builtin":"weighted"}),
        json!({"Handled":true,"handled":false,"AuthID":"", "auth_id":"high"}),
    ] {
        first.respond("fixture.pick", invalid).await;
        let result = host
            .pick(&request(), None, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(result.auth_id, "low");
        let observations = std::mem::take(&mut *observed.lock().unwrap());
        assert_eq!(observations.len(), 2);
        assert_eq!(observations[0].1["Candidates"].as_array().unwrap().len(), 1);
        assert_eq!(
            observations[1].1["Candidates"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["ID"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["low", "high", "middle"]
        );
    }
    // A selected ID wins over even an unknown delegate, matching Go normalization.
    first
        .respond(
            "fixture.pick",
            json!({"Handled":true,"AuthID":"high","DelegateBuiltin":"unknown"}),
        )
        .await;
    let result = host
        .pick(&request(), None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.auth_id, "high");
    assert_eq!(observed.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejection_aliases_defaults_and_object_body_normalization() {
    let observed = Observations::default();
    let fixture = Fixture::new("reject", json!({"scheduler":true}), 11, observed, None).await;
    let host = PluginSchedulers::new(Arc::from([fixture.adapter.clone()]));
    for (response, status, retry, body) in [
        (
            json!({"handled":true,"reject":true,"reject_http_status":399,"reject_retry_after_seconds":-3,"reject_body":[1]}),
            0,
            0,
            None,
        ),
        (
            json!({"Handled":true,"Reject":true,"RejectHTTPStatus":600,"RejectBody":"{}"}),
            0,
            0,
            None,
        ),
        (
            json!({"Handled":true,"handled":false,"Reject":true,"RejectCode":" ","RejectReason":" ","RejectHTTPStatus":429,"reject_http_status":503,"RejectRetryAfterSeconds":7,"RejectBody":{"error":{"code":"quota"}},"reject_body":{"ignored":true},"ExcludeCandidates":["high"]}),
            429,
            7,
            Some(json!({"error":{"code":"quota"}})),
        ),
        (
            json!({"handled":true,"reject":true,"reject_http_status":599,"reject_retry_after_seconds":0,"RejectBody":null,"reject_body":{"ignored":true}}),
            599,
            0,
            None,
        ),
    ] {
        fixture.respond("fixture.pick", response).await;
        let result = host
            .pick(&request(), None, CancellationToken::new())
            .await
            .unwrap();
        assert!(result.handled && result.reject);
        assert_eq!(result.reject_code, "auth_unavailable");
        assert_eq!(
            result.reject_reason,
            "scheduler rejected candidate selection"
        );
        assert_eq!(result.reject_http_status, status);
        assert_eq!(result.reject_retry_after_seconds, retry);
        assert_eq!(result.reject_body, body);
        assert!(result.exclude_candidates.is_empty());
    }
    fixture
        .respond(
            "fixture.pick",
            json!({"handled":true,"reject":true,"reject_code":" quota ","reject_reason":" busy "}),
        )
        .await;
    let result = host
        .pick(&request(), None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.reject_code, "quota");
    assert_eq!(result.reject_reason, "busy");
    for delegate in ["round-robin", "fill-first"] {
        fixture.respond("fixture.pick", json!({"handled":true,"delegate_builtin":delegate,"exclude_candidates":[" high ","", "high"]})).await;
        let result = host
            .pick(&request(), None, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(result.delegate_builtin, delegate);
        assert_eq!(result.exclude_candidates, ["high"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuity_is_bound_to_first_active_scheduler_and_preserves_wire_contract() {
    let observed = Observations::default();
    let only = Fixture::new(
        "continuity-only",
        json!({"scheduler_continuity":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let first = Fixture::new(
        "first",
        json!({"scheduler":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let second = Fixture::new(
        "second",
        json!({"scheduler":true,"scheduler_continuity":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let host = PluginSchedulers::new(Arc::from([
        only.adapter.clone(),
        first.adapter.clone(),
        second.adapter.clone(),
    ]));
    let context = context();
    let input = SchedulerContinuityRequest {
        request_id: context.request_id.to_string(),
        trace_id: "trace".into(),
        execution_session_id: "execution".into(),
        canonical_session_id: "canonical".into(),
        provider: "codex".into(),
        providers: vec!["codex".into()],
        model: "model".into(),
        requested_model: "alias".into(),
        stream: true,
        phase: "pre_output_429".into(),
        attempt: 2,
        elapsed_ms: 75,
        options: request().options,
        candidates: vec![SchedulerContinuityCandidate {
            id: "cooled".into(),
            provider: "codex".into(),
            priority: 4,
            status: "active".into(),
            in_cooldown: true,
            cooldown_reason: "credential_quota".into(),
            cooldown_until: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            attributes: BTreeMap::from([("route".into(), "safe".into())]),
        }],
    };
    assert!(!host.has_continuity());
    assert_eq!(
        host.continuity(&input, Some(context.clone()), CancellationToken::new())
            .await
            .unwrap(),
        None
    );
    assert!(observed.lock().unwrap().is_empty());
    first.adapter.native.shutdown();
    assert!(host.has_continuity());
    for (wire, decision, poll, budget, reason) in [
        (
            json!({"decision":" WAIT ","poll_interval_ms":25,"wait_budget_ms":1000,"reason":" quota "}),
            "wait",
            25,
            1000,
            "quota",
        ),
        (
            json!({"Decision":" READY ","decision":"wait","PollIntervalMs":0,"poll_interval_ms":90,"WaitBudgetMs":-1,"wait_budget_ms":9,"Reason":" primary ","reason":"alternate"}),
            "ready",
            0,
            -1,
            "primary",
        ),
        (
            json!({"Decision":null,"decision":" DISABLED ","Reason":null,"reason":" fallback "}),
            "disabled",
            0,
            0,
            "fallback",
        ),
        (json!({}), "", 0, 0, ""),
        (json!({"decision":" Future "}), "future", 0, 0, ""),
    ] {
        second.respond("fixture.continuity", wire).await;
        let result = host
            .continuity(&input, Some(context.clone()), CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result,
            SchedulerContinuityResponse {
                decision: decision.into(),
                poll_interval_ms: poll,
                wait_budget_ms: budget,
                reason: reason.into()
            }
        );
    }
    let observations = observed.lock().unwrap();
    assert_eq!(observations.len(), 5);
    for (id, value, bound) in observations.iter() {
        assert_eq!(id, "second");
        // Continuity uses CPA's direct SDK RPC shape.
        assert_eq!(*bound, None);
        assert_eq!(
            value["plugin"],
            json!({"Name":"second","Version":"fixture","Author":"fixture","GitHubRepository":"https://example.invalid/fixture","Logo":"","ConfigFields":null})
        );
        assert_eq!(value["request_id"], input.request_id);
        assert_eq!(value["canonical_session_id"], "canonical");
        assert_eq!(value["execution_session_id"], "execution");
        assert_eq!(value["phase"], "pre_output_429");
        assert_eq!(value["attempt"], 2);
        assert_eq!(value["elapsed_ms"], 75);
        assert_eq!(
            value["options"]["Headers"]["X-Multi"],
            json!(["one", "two"])
        );
        assert_eq!(
            value["candidates"][0],
            json!({"id":"cooled","provider":"codex","priority":4,"status":"active","in_cooldown":true,"cooldown_reason":"credential_quota","cooldown_until":"2026-01-01T00:00:00Z","attributes":{"route":"safe"}})
        );
        assert!(value.get("Plugin").is_none());
        assert!(value.get("host_callback_id").is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_schema11_pick_preserves_metadata_and_binds_context_without_cancellation() {
    let observed = Observations::default();
    let fixture = Fixture::new(
        "metadata",
        json!({"scheduler":true,"scheduler_pick_cancel":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    fixture
        .respond("fixture.pick", json!({"Handled":true,"AuthID":"high"}))
        .await;
    let host = PluginSchedulers::new(Arc::from([fixture.adapter.clone()]));
    let context = context();
    for supplied in [
        None,
        Some(json!("selection-provided")),
        Some(json!(" selection-trimmed ")),
        Some(json!("")),
        Some(json!(" \t")),
        Some(Value::Null),
        Some(json!(42)),
    ] {
        let mut input = request();
        if let Some(id) = supplied {
            input.options.metadata.insert("selection_id".into(), id);
        }
        let mut expected_metadata = input.options.metadata.clone();
        let result = host
            .pick(&input, Some(context.clone()), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(result.auth_id, "high");
        let observations = std::mem::take(&mut *observed.lock().unwrap());
        assert_eq!(observations.len(), 1);
        let (_, pick, bound) = &observations[0];
        assert_eq!(*bound, Some(context.request_id));
        assert!(pick.get("selection_id").is_none());
        let id = pick["Options"]["Metadata"]["selection_id"]
            .as_str()
            .unwrap();
        if let Some(supplied) = input
            .options
            .metadata
            .get("selection_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
        {
            assert_eq!(id, supplied);
        } else {
            assert!(uuid::Uuid::parse_str(id).is_ok());
            expected_metadata.insert("selection_id".into(), json!(id));
        }
        assert_eq!(pick["Options"]["Metadata"], json!(expected_metadata));
        assert_eq!(pick["Options"]["Headers"], json!(input.options.headers));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_schema11_pick_cancel_notification_unblocks_call_and_cancellation_wins() {
    for supplied in [None, Some(" selection-provided ")] {
        let observed = Observations::default();
        let cancel = CancellationToken::new();
        let fixture = Fixture::new(
            "cancel",
            json!({"scheduler":true,"scheduler_pick_cancel":true}),
            11,
            observed.clone(),
            Some(cancel.clone()),
        )
        .await;
        fixture
            .respond("fixture.pick", json!({"Handled":true,"AuthID":"high"}))
            .await;
        fixture
            .respond("fixture.wait_for_cancel", Value::Null)
            .await;
        let host = PluginSchedulers::new(Arc::from([fixture.adapter.clone()]));
        let context = context();
        let mut input = request();
        if let Some(id) = supplied {
            input
                .options
                .metadata
                .insert("selection_id".into(), json!(id));
        }
        let error = host
            .pick(&input, Some(context.clone()), cancel)
            .await
            .unwrap_err();
        let PluginError::Rpc(error) = error else {
            panic!("cancellation classification lost")
        };
        assert_eq!(error.code, "canceled");
        let observations = observed.lock().unwrap();
        assert_eq!(observations.len(), 2);
        let pick = &observations[0].1;
        let notification = &observations[1].1;
        assert_eq!(observations[0].2, Some(context.request_id));
        assert_eq!(observations[1].2, None);
        assert!(pick.get("selection_id").is_none());
        let id = pick["Options"]["Metadata"]["selection_id"]
            .as_str()
            .unwrap();
        if let Some(supplied) = supplied {
            assert_eq!(id, supplied);
        } else {
            assert!(uuid::Uuid::parse_str(id).is_ok());
        }
        assert_eq!(pick["Options"]["Metadata"]["safe"], json!({"nested":[1,2]}));
        assert_eq!(pick["Options"]["Headers"], json!(input.options.headers));
        assert_eq!(notification["selection_id"], id.trim());
        assert_eq!(notification["plugin"], pick["Plugin"]);
        assert_eq!(notification["reason"], "canceled");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_errors_stop_chain_malformed_aliases_fail_and_closed_plugins_are_skipped() {
    let observed = Observations::default();
    let first = Fixture::new(
        "first",
        json!({"scheduler":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let second = Fixture::new(
        "second",
        json!({"scheduler":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    let host = PluginSchedulers::new(Arc::from([first.adapter.clone(), second.adapter.clone()]));
    first.adapter.native.rpc::<Value>(CancellationToken::new(), "fixture.pick", &json!({"ok":false,"error":{"code":"quota","message":"busy","http_status":429,"retry_after_seconds":0}})).await.unwrap();
    let error = host
        .pick(&request(), None, CancellationToken::new())
        .await
        .unwrap_err();
    let PluginError::Rpc(error) = error else {
        panic!("structured error lost")
    };
    assert_eq!(error.code, "quota");
    assert_eq!(error.http_status, 429);
    assert_eq!(error.retry_after_seconds, Some(0));
    assert_eq!(observed.lock().unwrap().len(), 1);
    assert!(first.adapter.is_active());
    for malformed in [
        json!({"Handled":true,"AuthID":"high","auth_id":42}),
        json!({"exclude_candidates":"high"}),
        json!({"ExcludeCandidates":[1]}),
    ] {
        first.respond("fixture.pick", malformed).await;
        assert!(matches!(
            host.pick(&request(), None, CancellationToken::new()).await,
            Err(PluginError::Json(_))
        ));
    }
    // Pascal null scalars fall back to snake aliases; raw null exclusions instead win.
    first.respond("fixture.pick", json!({"Handled":null,"handled":true,"AuthID":null,"auth_id":" high ","ExcludeCandidates":null,"exclude_candidates":["high"]})).await;
    let result = host
        .pick(&request(), None, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.auth_id, "high");
    assert!(result.exclude_candidates.is_empty());
    // Declining an empty offer does not suppress later schedulers/delegation.
    first
        .respond("fixture.pick", json!({"handled":false}))
        .await;
    second
        .respond(
            "fixture.pick",
            json!({"handled":true,"delegate_builtin":"round-robin"}),
        )
        .await;
    let empty = SchedulerPickRequest::default();
    assert_eq!(
        host.pick(&empty, None, CancellationToken::new())
            .await
            .unwrap()
            .delegate_builtin,
        "round-robin"
    );
    let canceled = CancellationToken::new();
    canceled.cancel();
    observed.lock().unwrap().clear();
    let error = host.pick(&request(), None, canceled).await.unwrap_err();
    assert!(matches!(error, PluginError::Rpc(error) if error.code == "canceled"));
    assert!(observed.lock().unwrap().is_empty());
    first.adapter.native.shutdown();
    second
        .respond("fixture.pick", json!({"handled":true,"auth_id":"high"}))
        .await;
    observed.lock().unwrap().clear();
    assert_eq!(
        host.pick(&request(), None, CancellationToken::new())
            .await
            .unwrap()
            .auth_id,
        "high"
    );
    assert_eq!(observed.lock().unwrap()[0].0, "second");
    second.adapter.native.shutdown();
    assert!(!host.has_scheduler());
    assert!(!host.wants_all_priority_candidates());
    assert_eq!(
        host.pick(&request(), None, CancellationToken::new())
            .await
            .unwrap(),
        SchedulerPickResponse::default()
    );
    let canceled = CancellationToken::new();
    canceled.cancel();
    assert_eq!(
        host.continuity(&SchedulerContinuityRequest::default(), None, canceled)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_public_codex_continuity_waits_then_reselects_current_candidates() {
    use axum::{
        Router,
        body::{Body, to_bytes},
        routing::any,
    };
    use http::{HeaderMap, Request, StatusCode};
    use oxyproxy_api::{
        config::Config,
        core::{AttemptOutcome, CredentialSnapshot, SelectionRequest, coordinator::Coordinator},
        http::public::{inference, responses, state::PublicState},
        logging::{Logger, LoggingConfig},
        providers::{ProviderExecutor, codex::CodexProvider},
        registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
        runtime::RuntimeTasks,
        scheduler::{RetryConfig, Scheduler, SchedulerConfig},
        transport::Transport,
    };
    use std::{
        sync::RwLock,
        time::{Duration, Instant},
    };
    use tower::ServiceExt;

    let observed = Observations::default();
    let mut plugin = Fixture::new(
        "http-continuity",
        json!({"scheduler":true,"scheduler_continuity":true}),
        11,
        observed.clone(),
        None,
    )
    .await;
    plugin
        .respond(
            "fixture.pick",
            json!({"handled":true,"delegate_builtin":"fill-first"}),
        )
        .await;
    for (variant, (path, body, structured, pre_admission, request_retry)) in [
        ("/v1/responses", json!({"model":"team/gpt-5.4","input":"immutable","stream":true}), false, false, 1),
        ("/v1/chat/completions", json!({"model":"team/gpt-5.4","messages":[{"role":"user","content":"immutable"}],"stream":true}), true, false, 1),
        ("/v1/messages", json!({"model":"team/gpt-5.4","messages":[{"role":"user","content":"immutable"}],"max_tokens":32,"stream":true}), true, false, 1),
        ("/v1beta/models/team/gpt-5.4:streamGenerateContent?alt=sse", json!({"contents":[{"role":"user","parts":[{"text":"immutable"}]}]}), true, false, 1),
        ("/v1/responses", json!({"model":"team/gpt-5.4","input":"immutable","stream":false}), true, false, 1),
        ("/v1/responses/compact", json!({"model":"team/gpt-5.4","input":"immutable"}), false, false, 1),
        ("/v1/responses", json!({"model":"team/gpt-5.4","input":"immutable","stream":true}), false, true, 1),
        ("/v1/responses", json!({"model":"team/gpt-5.4","input":"immutable","stream":true}), false, false, 0),
    ].into_iter().enumerate() {
        observed.lock().unwrap().clear();
        while plugin.events.try_recv().is_ok() {}
        plugin.respond("fixture.continuity", json!({"decision":"wait",
            "poll_interval_ms":if pre_admission { 5000 } else { 10 },
            "wait_budget_ms":if pre_admission { 30000 } else { 1000 }})).await;
        plugin.respond("fixture.continuity_next", json!({"Decision":"ready"})).await;
        let (send, mut received) = tokio::sync::mpsc::unbounded_channel();
        let upstream = Router::new().fallback(any(move |headers: HeaderMap, bytes: bytes::Bytes| {
            let send = send.clone();
            async move {
                let auth = headers["authorization"].to_str().unwrap().to_owned();
                let request: Value = serde_json::from_slice(&bytes).unwrap();
                send.send((auth.clone(), request)).unwrap();
                if auth == "Bearer secret-c1" {
                    let error = json!({"type":"response.failed","response":{"error":{
                        "type":"usage_limit_reached","status":429,"message":"quota reached"}}});
                    (if structured { StatusCode::OK } else { StatusCode::TOO_MANY_REQUESTS },
                        [("content-type", "text/event-stream"), ("retry-after", "60")],
                        if structured { format!("data: {error}\n\n") }
                        else { json!({"error":{"type":"usage_limit_reached","message":"quota reached"}}).to_string() })
                } else {
                    assert_eq!(auth, "Bearer secret-c2");
                    let response = json!({"id":"fresh","object":"response","model":"gpt-5.4","status":"completed",
                        "output":[{"id":"message","type":"message","role":"assistant","status":"completed",
                            "content":[{"type":"output_text","text":"fresh","annotations":[]}]}],
                        "usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}});
                    let wire = if path.ends_with("/compact") { response.to_string() }
                        else { format!("data: {}\n\ndata: {}\n\n", json!({"type":"response.output_text.delta","delta":"fresh","output_index":0,"content_index":0}), json!({"type":"response.completed","response":response})) };
                    (StatusCode::OK, [("content-type", "text/event-stream"), ("retry-after", "0")], wire)
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap(); });
        let directory = tempfile::tempdir().unwrap();
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            retry:RetryConfig { request_retry, ..Default::default() }, ..Default::default()
        }));
        let registry = Arc::new(ModelRegistry::default());
        for (id, priority) in [("c1", 10), ("c2", 0)] {
            scheduler.register(Arc::new(CredentialSnapshot {
                id:id.into(), provider:"codex".into(), prefix:"team".into(), status:"active".into(), priority,
                disabled:id == "c2",
                capacity:1, proxy_url:"direct".into(), models:vec![Arc::from("team/gpt-5.4")].into(),
                attributes:BTreeMap::from([("api_key".into(),format!("secret-{id}")), ("base_url".into(),base.clone())]),
                metadata:if request_retry == 0 {
                    BTreeMap::from([("request_retry".into(), json!(1))])
                } else { BTreeMap::new() },
                ..Default::default()
            })).unwrap();
            registry.register(id.into(), "codex".into(), vec![Arc::new(ModelInfo { id:"team/gpt-5.4".into(), ..Default::default() })].into());
        }
        if pre_admission {
            let lease = scheduler.acquire(&SelectionRequest { provider:"codex".into(), model:"team/gpt-5.4".into(),
                pinned:Some("c1".into()), ..Default::default() }, Instant::now()).unwrap();
            scheduler.complete(lease, AttemptOutcome { status:Some(429), credential_scoped:true,
                retry_after:Some(Duration::from_secs(60)), ..Default::default() });
        }
        let config = Arc::new(Config::parse_yaml(if pre_admission {
            b"port: 0\napi-keys: [continuity-client]\nstreaming: {keepalive-seconds: 1}\n".as_slice()
        } else { b"port: 0\napi-keys: [continuity-client]\n".as_slice() }).unwrap());
        let tasks = Arc::new(RuntimeTasks::default());
        let coordinator = Arc::new(Coordinator::new(config.clone(), scheduler.clone(), registry, tasks.clone()));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor("codex".into(), Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()), None, None, Arc::new(json!({})), catalogs.clone(), None,
        ))));
        coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
        let logger = Arc::new(Logger::new(LoggingConfig { request_log:false, commercial_mode:false,
            error_logs_max_files:0, logs_max_total_size_mb:0, directory:directory.path().join("logs"), version:"fixture".into() }));
        let state = Arc::new(PublicState { coordinator, logger, config:Arc::new(RwLock::new(config)), catalogs,
            home:None, plugins:Arc::new(RwLock::new(Arc::from([plugin.adapter.clone()]))) });
        let app = inference::routes(state.clone()).merge(responses::http::routes(state));
        let (release, gate) = std::sync::mpsc::channel();
        *plugin.gate.lock().unwrap() = Some(gate);
        let mut pending = tokio::spawn(async move {
            let response = app.oneshot(Request::post(path).header("content-type", "application/json")
                .header("authorization", "Bearer continuity-client").body(Body::from(body.to_string())).unwrap()).await.unwrap();
            let status = response.status();
            let body = to_bytes(response.into_body(), 8 << 20).await.unwrap();
            (status, body)
        });
        let phase = tokio::select! {
            result = &mut pending => panic!("{path} variant {variant}: request finished before continuity phase: {result:?}"),
            phase = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let value = plugin.events.recv().await
                        .unwrap_or_else(|| panic!("{path} variant {variant}: plugin events closed before continuity phase"));
                    if value.get("phase").is_some() { break value; }
                }
            }) => phase.unwrap_or_else(|_| panic!("{path} variant {variant}: no continuity phase within fixture deadline")),
        };
        assert_eq!(phase["phase"], if pre_admission { "pre_admission" } else { "pre_output_429" });
        assert!(phase["candidates"].as_array().is_some_and(|candidates| !candidates.is_empty()));
        assert!(!phase["candidates"].to_string().contains("secret-"));
        assert_eq!(phase["candidates"].as_array().unwrap().iter().map(|candidate| candidate["id"].as_str().unwrap()).collect::<Vec<_>>(), vec!["c1"]);
        let mut current = (*scheduler.credential("c2").unwrap()).clone();
        current.disabled = false;
        scheduler.register(Arc::new(current)).unwrap();
        release.send(()).unwrap();
        let (status, bytes) = tokio::time::timeout(Duration::from_secs(10), pending).await
            .unwrap_or_else(|_| panic!("{path} variant {variant}: request did not complete after continuity release"))
            .unwrap_or_else(|error| panic!("{path} variant {variant}: request task failed: {error}"));
        if pre_admission { assert!(String::from_utf8_lossy(&bytes).contains(": keep-alive")); }
        assert_eq!(status, StatusCode::OK, "{path}: {}", String::from_utf8_lossy(&bytes));
        assert!(String::from_utf8_lossy(&bytes).contains("fresh"), "{path}: {}", String::from_utf8_lossy(&bytes));
        tasks.join().await.unwrap();
        let mut wires = Vec::new();
        while let Ok(wire) = received.try_recv() { wires.push(wire); }
        assert_eq!(wires.iter().map(|(auth, _)| auth.as_str()).collect::<Vec<_>>(),
            if pre_admission { vec!["Bearer secret-c2"] } else { vec!["Bearer secret-c1", "Bearer secret-c2"] });
        for (_, wire) in &wires {
            assert_eq!(wire["model"], "gpt-5.4");
            assert!(wire.to_string().contains("immutable"));
        }
        let observations = observed.lock().unwrap();
        let gates: Vec<_> = observations.iter().filter(|(_, value, _)| value.get("phase").is_some()).collect();
        let pick_binding = observations
            .iter()
            .find(|(_, value, _)| value.get("phase").is_none())
            .map(|(_, _, bound)| *bound)
            .expect("scheduler pick observation");
        assert!(pick_binding.is_some());
        assert_eq!(gates.len(), 2);
        assert_eq!(gates[0].1["attempt"], Value::Null);
        assert_eq!(gates[1].1["attempt"], 1);
        assert!(!gates[1].1["candidates"].as_array().unwrap().is_empty());
        for (_, value, bound) in observations.iter() {
            if value.get("phase").is_some() {
                // Continuity uses CPA's direct SDK RPC shape.
                assert_eq!(*bound, None);
                assert_eq!(value["request_id"], gates[0].1["request_id"]);
                assert_eq!(value["model"], "team/gpt-5.4");
                assert_eq!(value["requested_model"], "team/gpt-5.4");
                assert!(!value["candidates"].to_string().contains("secret-"));
            } else {
                assert_eq!(*bound, pick_binding);
            }
        }
        drop(observations);
        server.abort();
    }
}
