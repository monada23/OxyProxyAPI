//! The executable's tracing bridge; embedding applications retain subscriber ownership.
use super::{
    AppEntry, AppLogger,
    app::{FIELD_ORDER, PLAN_FIELDS},
    diagnostics::redact_app_text,
    format_app_entry,
};
use crate::config::Config;
use ::tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
    subscriber::Interest,
};
use chrono::Utc;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Write},
    sync::{Arc, OnceLock, RwLock},
};
use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};

struct Binding {
    logger: Arc<AppLogger>,
    config: Arc<RwLock<Arc<Config>>>,
}

#[derive(Clone, Default)]
pub struct AppTracing {
    binding: Arc<OnceLock<Binding>>,
}

impl AppTracing {
    /// Freeze the actual application's writer and published configuration, not a second logger.
    pub fn bind(&self, logger: Arc<AppLogger>, config: Arc<RwLock<Arc<Config>>>) -> bool {
        self.binding.set(Binding { logger, config }).is_ok()
    }

    fn enabled_event(&self, metadata: &Metadata<'_>) -> bool {
        // Dependency wire diagnostics are not application logs and may contain request secrets.
        if metadata.target() != "oxyproxy_api" && !metadata.target().starts_with("oxyproxy_api::") {
            return false;
        }
        let debug = self.binding.get().is_some_and(|binding| {
            binding
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .value["debug"]
                .as_bool()
                .unwrap_or(false)
        });
        *metadata.level() <= if debug { Level::DEBUG } else { Level::INFO }
    }
}

static PROCESS: OnceLock<Option<AppTracing>> = OnceLock::new();

/// Call only from native process startup, before bootstrap plugins can call host.log.
/// A subscriber installed by an embedding caller is never replaced.
pub fn install_process_tracing() -> bool {
    PROCESS
        .get_or_init(|| {
            let bridge = AppTracing::default();
            ::tracing::subscriber::set_global_default(
                tracing_subscriber::registry().with(bridge.clone()),
            )
            .ok()
            .map(|()| bridge)
        })
        .is_some()
}

/// No-op unless this executable successfully installed its own subscriber; binds once.
pub fn bind_process_tracing(logger: Arc<AppLogger>, config: Arc<RwLock<Arc<Config>>>) -> bool {
    PROCESS
        .get()
        .and_then(Option::as_ref)
        .is_some_and(|bridge| bridge.bind(logger, config))
}

#[derive(Default)]
struct Fields(BTreeMap<String, Value>);
impl Fields {
    fn accepts(name: &str) -> bool {
        matches!(
            name,
            "message" | "request_id" | "plugin" | "err" | "path" | "active_path" | "retired_path"
        ) || FIELD_ORDER.contains(&name)
            || PLAN_FIELDS.contains(&name)
    }

    fn redact_nested(value: &mut Value) {
        match value {
            Value::String(text) => *text = redact_app_text(text),
            Value::Array(values) => values.iter_mut().for_each(Self::redact_nested),
            Value::Object(values) => {
                for (key, value) in values {
                    let sensitive = [
                        "token",
                        "secret",
                        "password",
                        "authorization",
                        "cookie",
                        "header",
                        "context",
                        "credential",
                        "api_key",
                        "api-key",
                        "apikey",
                    ]
                    .iter()
                    .any(|part| {
                        key.as_bytes()
                            .windows(part.len())
                            .any(|window| window.eq_ignore_ascii_case(part.as_bytes()))
                    });
                    if sensitive {
                        *value = Value::String("[REDACTED]".into());
                    } else {
                        Self::redact_nested(value);
                    }
                }
            }
            _ => {}
        }
    }

    fn insert(&mut self, name: &str, value: Value) {
        if !Self::accepts(name) {
            return;
        }
        let name = match name {
            "plugin" => "plugin_id",
            "err" => "error",
            name => name,
        };
        // Opaque context/header/token fields never enter this map, even via Debug.
        // The formatter accepts scalar credential identity, not a credential snapshot.
        let value = match value {
            Value::String(text) => {
                if matches!(name, "credential" | "auth_id" | "auth_index")
                    && text.contains(['{', '[', '\r', '\n'])
                {
                    Value::String("[REDACTED]".into())
                } else if name == "error" {
                    Value::String(super::safe_diagnostic(&text))
                } else {
                    Value::String(redact_app_text(&text))
                }
            }
            Value::Array(_) | Value::Object(_)
                if matches!(name, "credential" | "auth_id" | "auth_index") =>
            {
                return;
            }
            mut value => {
                Self::redact_nested(&mut value);
                value
            }
        };
        self.0.insert(name.into(), value);
    }
}
impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "app_fields" {
            // host.log transports structured values, never its raw request/context.
            if let Ok(values) = serde_json::from_str::<BTreeMap<String, Value>>(value) {
                for (key, value) in values {
                    let key = key.trim();
                    if !matches!(key, "message" | "request_id" | "plugin" | "plugin_id") {
                        self.insert(key, value);
                    }
                }
            }
        } else if Self::accepts(field.name()) {
            self.insert(field.name(), Value::String(value.into()));
        }
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field.name(), value.into());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field.name(), value.into());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field.name(), value.into());
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field.name(), value.into());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if Self::accepts(field.name()) || field.name() == "app_fields" {
            self.record_str(field, &format!("{value:?}"));
        }
    }
}

impl<S> Layer<S> for AppTracing
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        // Recheck the published debug setting at every call, including previously disabled sites.
        Interest::sometimes()
    }

    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        metadata.is_span() || self.enabled_event(metadata)
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut fields = Fields::default();
            attrs.record(&mut fields);
            span.extensions_mut().insert(fields);
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id)
            && let Some(fields) = span.extensions_mut().get_mut::<Fields>()
        {
            values.record(fields);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let metadata = event.metadata();
        if !self.enabled_event(metadata) {
            return;
        }
        let mut fields = Fields::default();
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                if let Some(parent) = span.extensions().get::<Fields>() {
                    fields.0.extend(parent.0.clone());
                }
            }
        }
        event.record(&mut fields);
        let message = fields
            .0
            .remove("message")
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default();
        let request_id = fields
            .0
            .remove("request_id")
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default();
        let entry = AppEntry {
            timestamp: Utc::now(),
            level: match *metadata.level() {
                Level::ERROR => "error",
                Level::WARN => "warn",
                Level::INFO => "info",
                Level::DEBUG => "debug",
                Level::TRACE => "trace",
            },
            message: &message,
            request_id: &request_id,
            caller: metadata.file().zip(metadata.line()),
            fields: &fields.0,
        };
        if let Some(binding) = self.binding.get() {
            // A broken sink must not fail the request or recursively log through itself.
            let _ = binding.logger.emit(&entry);
        } else {
            // Base-logger startup output is explicitly ephemeral until the app owns its sinks.
            let _ = io::stdout()
                .lock()
                .write_all(format_app_entry(&entry).as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::HomeAppForwarder;

    #[tokio::test]
    async fn actual_events_follow_published_config_and_span_context_without_debugging_secrets() {
        struct Opaque;
        impl fmt::Debug for Opaque {
            fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
                panic!("opaque request/credential/header context must never be formatted")
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let home = HomeAppForwarder::start(1);
        let logger =
            Arc::new(AppLogger::new(directory.path().into(), true, 0, home.clone()).unwrap());
        let config = Arc::new(RwLock::new(Arc::new(
            Config::parse_yaml(b"debug: false\n").unwrap(),
        )));
        let layer = AppTracing::default();
        assert!(layer.bind(logger.clone(), config.clone()));
        assert!(!layer.bind(logger.clone(), config.clone()));
        let dispatch = ::tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        let (hook, guard) = logger.install_tui_hook();
        ::tracing::dispatcher::with_default(&dispatch, || {
            let span = ::tracing::debug_span!(target: "oxyproxy_api::test", "request", request_id = "abcdefgh-initial", context = ?Opaque);
            span.record("request_id", "12345678-updated");
            span.in_scope(|| {
                let emit_debug = || ::tracing::debug!(target: "oxyproxy_api::test", "dynamic debug");
                emit_debug();
                let mut next = (**config.read().unwrap()).clone();
                next.value["debug"] = true.into();
                *config.write().unwrap() = Arc::new(next.clone());
                emit_debug();
                ::tracing::trace!(target: "oxyproxy_api::test", "hidden trace");
                next.value["debug"] = false.into();
                *config.write().unwrap() = Arc::new(next);
                emit_debug();
                ::tracing::info!(target: "oxyproxy_api::test", provider = "provider", model = "model", plugin = "native", budget = 19, reused = true, context = ?Opaque, headers = ?Opaque, token = ?Opaque, error = "authorization=Bearer private-token", "actual event");
                ::tracing::info!(target: "oxyproxy_api::test", app_fields = %r#"{"operation":"copilot_plan","hydra_scores":{"model":3,"access_token":"nested-secret"},"steps":["one","two"]}"#, "structured plan");
                ::tracing::warn!(target: "wreq::wire", "dependency wire content must not be logged");
                let long = "z".repeat(1200);
                ::tracing::info!(target: "oxyproxy_api::test", "{long}");
            });
        });
        let lines = hook.drain();
        assert_eq!(lines.len(), 4);
        let text = std::fs::read_to_string(directory.path().join("main.log")).unwrap();
        assert_eq!(text.matches("dynamic debug").count(), 1);
        assert!(
            text.contains("[-updated] [info ") && text.contains("[tracing.rs:"),
            "{text}"
        );
        assert!(text.contains("provider=provider model=model plugin_id=native"));
        assert!(text.contains("budget=19") && text.contains("reused=true"));
        assert!(text.contains(&"z".repeat(1200)));
        assert!(text.contains("model:3") && text.contains("steps=[one two]"));
        assert!(!text.contains("nested-secret"));
        assert!(
            !text.contains("private-token")
                && !text.contains("hidden trace")
                && !text.contains("wire content")
        );
        drop(guard);
        home.stop().await;
    }
}
