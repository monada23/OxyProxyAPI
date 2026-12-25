use std::{
    process::Command,
    sync::{Arc, Condvar, Mutex, RwLock},
};

use futures_util::poll;
use oxyproxy_api::{
    config::Config,
    core::usage_publication::UsagePublisher,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    plugin::{HostCallContext, NativePlugin, adapters::PluginAdapter, services::UsageRecord},
    runtime::{
        redis_output::RedisOutput, usage_output::UsageOutput, usage_publication::UsagePublication,
    },
};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

type Plugins = Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>;

struct Native {
    _root: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    records: mpsc::UnboundedReceiver<Value>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl Native {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("usage.c");
        let library = root
            .path()
            .join(format!("usage.{}", std::env::consts::DLL_EXTENSION));
        std::fs::write(&source, include_str!("fixtures/plugin/usage_replacement.c")).unwrap();
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(source)
            .arg("-o")
            .arg(library.clone())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (sender, records) = mpsc::unbounded_channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let blocked = gate.clone();
        let native = NativePlugin::load(
            "usage",
            library,
            Arc::new(move |_: HostCallContext, method, bytes| {
                assert_eq!(method, "fixture.usage");
                sender.send(serde_json::from_slice(bytes).unwrap()).unwrap();
                let (lock, changed) = &*blocked;
                let mut block = lock.lock().unwrap();
                while *block {
                    block = changed.wait(block).unwrap();
                }
                Ok(br#"{"ok":true,"result":null}"#.to_vec())
            }),
        )
        .unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        Self {
            _root: root,
            adapter,
            records,
            gate,
        }
    }

    fn block(&self, block: bool) {
        *self.gate.0.lock().unwrap() = block;
        self.gate.1.notify_all();
    }

    async fn rpc(&self, method: &str) {
        self.adapter
            .native
            .rpc::<Value>(CancellationToken::new(), method, &json!({}))
            .await
            .unwrap();
    }

    async fn record(&mut self) -> String {
        tokio::time::timeout(std::time::Duration::from_secs(5), self.records.recv())
            .await
            .unwrap()
            .unwrap()["RequestID"]
            .as_str()
            .unwrap()
            .to_owned()
    }
}

impl Drop for Native {
    fn drop(&mut self) {
        self.block(false);
        self.adapter.native.shutdown();
    }
}

fn publisher(native: &Native) -> (Arc<UsagePublication>, Plugins, Arc<RedisOutput>) {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(b"usage-statistics-enabled: false\n").unwrap(),
    )));
    let plugins = Arc::new(RwLock::new(Arc::from([native.adapter.clone()])));
    let redis = Arc::new(RedisOutput::new(
        config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    redis.set_enabled(true);
    (
        Arc::new(UsagePublication::new(
            redis.clone(),
            config,
            plugins.clone(),
        )),
        plugins,
        redis,
    )
}

async fn publish(publisher: &UsagePublication, id: &str) {
    let cancel = CancellationToken::new();
    cancel.cancel();
    let mut record = UsageRecord::default();
    record.request_id = id.into();
    publisher.publish(record, cancel).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_arriving_without_published_adapter_replays_once_after_recovery() {
    let mut old = Native::new().await;
    let mut replacement = Native::new().await;
    let (publisher, plugins, redis) = publisher(&old);
    assert!(
        publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    old.rpc("plugin.quiesce").await;
    *plugins.write().unwrap() = Arc::from([]);
    publish(&publisher, "disabled-statistics").await;
    *redis.config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"usage-statistics-enabled: true\n").unwrap());
    publish(&publisher, "enabled-statistics").await;
    assert!(old.records.try_recv().is_err());
    assert!(replacement.records.try_recv().is_err());
    // Failed recovery leaves the queue intact across another configure attempt.
    assert!(
        publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    *plugins.write().unwrap() = Arc::from([replacement.adapter.clone()]);
    publisher.finish_usage_replacement("usage").await;
    assert_eq!(replacement.record().await, "disabled-statistics");
    assert_eq!(replacement.record().await, "enabled-statistics");
    assert!(old.records.try_recv().is_err());
    assert!(replacement.records.try_recv().is_err());
    let queued = redis.pop_oldest(10).await;
    assert_eq!(queued.len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&queued[0]).unwrap()["execution_id"],
        "enabled-statistics"
    );
    publisher.finish_usage_replacement("usage").await;
    assert!(redis.pop_oldest(10).await.is_empty());
    assert!(replacement.records.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_drains_callback_even_when_publishing_waiter_is_aborted() {
    let mut native = Native::new().await;
    let (publisher, _, _) = publisher(&native);
    native.block(true);
    let publishing = {
        let publisher = publisher.clone();
        tokio::spawn(async move { publish(&publisher, "admitted").await })
    };
    assert_eq!(native.record().await, "admitted");
    publishing.abort();
    assert!(publishing.await.unwrap_err().is_cancelled());
    let cancel = CancellationToken::new();
    let canceled_begin = publisher.begin_usage_replacement("usage", cancel.clone());
    tokio::pin!(canceled_begin);
    assert!(poll!(&mut canceled_begin).is_pending());
    cancel.cancel();
    assert!(!canceled_begin.await);
    let begin = publisher.begin_usage_replacement("usage", CancellationToken::new());
    tokio::pin!(begin);
    assert!(poll!(&mut begin).is_pending());
    publish(&publisher, "arrived-during-drain").await;
    assert!(native.records.try_recv().is_err());
    native.block(false);
    assert!(begin.await);
    native.rpc("plugin.quiesce").await;
    native.rpc("plugin.reconfigure").await;
    publisher.finish_usage_replacement("usage").await;
    assert_eq!(native.record().await, "arrived-during-drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_replay_queues_new_records_until_next_accepted_instance() {
    let mut first = Native::new().await;
    let mut second = Native::new().await;
    let (publisher, plugins, _) = publisher(&first);
    assert!(
        publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    publish(&publisher, "replay-in-flight").await;
    first.block(true);
    let replay = {
        let publisher = publisher.clone();
        tokio::spawn(async move { publisher.finish_usage_replacement("usage").await })
    };
    assert_eq!(first.record().await, "replay-in-flight");
    let begin = publisher.begin_usage_replacement("usage", CancellationToken::new());
    tokio::pin!(begin);
    assert!(poll!(&mut begin).is_pending());
    publish(&publisher, "next-instance").await;
    first.block(false);
    assert!(begin.await);
    replay.await.unwrap();
    first.rpc("plugin.quiesce").await;
    *plugins.write().unwrap() = Arc::from([second.adapter.clone()]);
    publisher.finish_usage_replacement("usage").await;
    assert_eq!(second.record().await, "next-instance");
    assert!(first.records.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_retries_transient_rpc_failure_and_shutdown_discards_pending_only() {
    let mut native = Native::new().await;
    let (publisher, _, _) = publisher(&native);
    assert!(
        publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    publish(&publisher, "retry").await;
    native.rpc("fixture.fail_next").await;
    publisher.finish_usage_replacement("usage").await;
    assert_eq!(native.record().await, "retry");
    assert!(
        publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    publish(&publisher, "discard-on-shutdown").await;
    publisher.clear_usage_replacements();
    publisher.finish_usage_replacement("usage").await;
    publish(&publisher, "after-shutdown").await;
    assert!(
        !publisher
            .begin_usage_replacement("usage", CancellationToken::new())
            .await
    );
    assert!(native.records.try_recv().is_err());
}
