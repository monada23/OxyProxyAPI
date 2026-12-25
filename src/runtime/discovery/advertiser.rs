use crate::{
    config::Config,
    runtime::{Result, RuntimeError, discovery::TxtOptions, process::environment::Environment},
};
use mdns_sd::{IfKind, IfPredicate, ServiceDaemon, ServiceInfo};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    fs,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, RwLock},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const REFRESH_INTERVAL: Duration = Duration::from_secs(15);
const DEFAULT_SUBTYPES: [&str; 5] = [
    "_chat-completions",
    "_responses",
    "_messages",
    "_generate-content",
    "_interactions",
];

#[derive(Clone, Debug, Eq, PartialEq)]
struct ServiceSpec {
    name: String,
    service_type: String,
    port: u16,
    subtypes: Vec<String>,
    txt: HashMap<String, String>,
    include: Vec<String>,
    exclude: Vec<String>,
    bind_ip: Option<IpAddr>,
}

fn configured_list(config: &Config, key: &str) -> Vec<String> {
    config
        .get(key)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn sanitize_subtype(value: &str) -> Option<String> {
    let value = value.trim();
    let label = value.strip_prefix('_').unwrap_or(value);
    (!label.is_empty()
        && label.len() <= 62
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'))
    .then(|| format!("_{label}"))
}

fn service_type(value: &str) -> Result<String> {
    let value = if value.trim().is_empty() {
        "_ai-gateway._tcp"
    } else {
        value.trim()
    };
    let service = value;
    let Some(name) = service
        .strip_prefix('_')
        .and_then(|value| value.strip_suffix("._tcp"))
    else {
        return Err(RuntimeError::Invalid(format!(
            "discovery: invalid service-type {value:?}"
        )));
    };
    if name.is_empty()
        || name.len() > 15
        || !name.bytes().any(|byte| byte.is_ascii_alphabetic())
        || name.contains("--")
        || name.starts_with('-')
        || name.ends_with('-')
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err(RuntimeError::Invalid(format!(
            "discovery: invalid service-type {value:?}"
        )));
    }
    Ok(format!("{service}.local."))
}

fn state_directory(env: &Environment) -> PathBuf {
    if let Some(writable) = env.lookup("WRITABLE_PATH") {
        return PathBuf::from(writable).join("discovery");
    }
    let home = env
        .lookup("HOME")
        .or_else(|| env.lookup("USERPROFILE"))
        .map(PathBuf::from);
    let root = if cfg!(target_os = "macos") {
        home.as_ref()
            .map(|home| home.join("Library/Application Support"))
    } else if cfg!(windows) {
        env.lookup("APPDATA").map(PathBuf::from)
    } else {
        env.lookup("XDG_CONFIG_HOME").map(PathBuf::from)
    };
    root.or_else(|| home.map(|home| home.join(".config")))
        .map(|root| root.join("cpa/discovery"))
        .unwrap_or_default()
}

fn instance_id(state: &Path) -> Result<String> {
    static IDS: LazyLock<Mutex<HashMap<PathBuf, String>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut ids = IDS.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(id) = ids.get(state) {
        return Ok(id.clone());
    }
    let path = state.join("instance_id");
    if !state.as_os_str().is_empty()
        && let Ok(bytes) = fs::read(&path)
    {
        let id = String::from_utf8_lossy(&bytes).trim().to_ascii_uppercase();
        if id.len() == 4 && id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            ids.insert(state.to_path_buf(), id.clone());
            return Ok(id);
        }
    }
    let id = uuid::Uuid::new_v4().simple().to_string()[..4].to_ascii_uppercase();
    if !state.as_os_str().is_empty()
        && let Err(error) = crate::runtime::atomic_write(&path, id.as_bytes())
    {
        tracing::warn!(%error, "discovery instance ID could not be persisted");
    }
    ids.insert(state.to_path_buf(), id.clone());
    Ok(id)
}

fn service_spec(
    config: &Config,
    endpoint: SocketAddr,
    bound_config: &Config,
    state: &Path,
) -> Result<Option<ServiceSpec>> {
    if !config
        .get("discovery.enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(None);
    }
    let bind_host = bound_config.host().trim();
    let configured_ip = if bind_host.is_empty() {
        None
    } else {
        Some(bind_host.parse::<IpAddr>().map_err(|_| {
            RuntimeError::Discovery(format!(
                "discovery: refusing LAN advertising for non-IP bind host {bind_host:?}"
            ))
        })?)
    };
    if endpoint.ip().is_loopback() || configured_ip.is_some_and(|ip| ip.is_loopback()) {
        return Ok(None);
    }
    let bind_ip = (!endpoint.ip().is_unspecified())
        .then_some(endpoint.ip())
        .or(configured_ip.filter(|ip| !ip.is_unspecified()));
    let configured = configured_list(config, "discovery.subtypes");
    let raw = if configured.is_empty() {
        DEFAULT_SUBTYPES.map(str::to_owned).to_vec()
    } else {
        configured
    };
    let mut seen_subtypes = HashSet::new();
    let mut subtypes = raw
        .iter()
        .filter_map(|subtype| sanitize_subtype(subtype))
        .filter(|subtype| seen_subtypes.insert(subtype.to_ascii_lowercase()))
        .collect::<Vec<_>>();
    if subtypes.is_empty() {
        subtypes.push(DEFAULT_SUBTYPES[0].to_owned());
    }
    let protocols = subtypes
        .iter()
        .map(|subtype| subtype.trim_start_matches('_').to_ascii_lowercase())
        .collect();
    let id = instance_id(state)?;
    let custom_name = config
        .get("discovery.service-name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let name = instance_name(custom_name, &id);
    let txt = crate::runtime::discovery::build_txt_records(&TxtOptions {
        protocols,
        instance_id: id,
        auth_required: config
            .get("discovery.auth-required")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        tls: bound_config
            .get("tls.enable")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..TxtOptions::default()
    })?
    .into_iter()
    .filter_map(|record| {
        let (key, value) = record.split_once('=')?;
        Some((key.to_owned(), value.to_owned()))
    })
    .collect();
    Ok(Some(ServiceSpec {
        name,
        service_type: service_type(
            config
                .get("discovery.service-type")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )?,
        port: endpoint.port(),
        subtypes,
        txt,
        include: configured_list(config, "discovery.interfaces.include"),
        exclude: configured_list(config, "discovery.interfaces.exclude"),
        bind_ip,
    }))
}

fn interface_predicate(
    include: Vec<String>,
    exclude: Vec<String>,
    bind_ip: Option<IpAddr>,
) -> IfPredicate {
    IfPredicate::new(move |interface| {
        if !interface.is_oper_up()
            || interface.is_loopback()
            || interface.is_p2p()
            || interface.ip().is_unspecified()
            || bind_ip.is_some_and(|ip| interface.ip() != ip)
        {
            return false;
        }
        let name = interface.name.to_lowercase();
        let matches = |patterns: &[String]| {
            patterns.iter().any(|pattern| {
                let pattern = pattern.trim().to_lowercase();
                !pattern.is_empty()
                    && pattern
                        .strip_suffix('*')
                        .map_or_else(|| name == pattern, |prefix| name.starts_with(prefix))
            })
        };
        if matches(&exclude) {
            return false;
        }
        if !include.is_empty() {
            return matches(&include);
        }
        ![
            "docker",
            "veth",
            "utun",
            "tailscale",
            "wg",
            "tun",
            "tap",
            "br-",
            "cni",
            "flannel",
            "virbr",
            "vmnet",
            "vboxnet",
            "awdl",
            "llw",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix))
            && [
                "en", "eth", "em", "igb", "ix", "re", "wl", "wlan", "wifi", "wi-fi", "ethernet",
                "bond",
            ]
            .iter()
            .any(|prefix| name.starts_with(prefix))
    })
}

fn instance_name(custom_name: &str, id: &str) -> String {
    let mut name = custom_name
        .chars()
        .filter(|character| !character.is_control())
        .collect::<String>()
        .trim()
        .to_owned();
    let suffix = format!("-{id}");
    if name.is_empty() || name.eq_ignore_ascii_case(&format!("CPA-{id}")) {
        return format!("CPA-{id}");
    }
    if name
        .to_ascii_uppercase()
        .ends_with(&suffix.to_ascii_uppercase())
    {
        name.truncate(name.len() - suffix.len());
        name = name.trim().to_owned();
    }
    while name.len() + suffix.len() > 63 {
        name.pop();
    }
    if name.is_empty() {
        format!("CPA-{id}")
    } else {
        format!("{name}{suffix}")
    }
}

struct RunningAdvertisement(Vec<(ServiceDaemon, String)>);

impl RunningAdvertisement {
    fn start(spec: &ServiceSpec) -> Result<Self> {
        let hostname = format!("cpa-{}.local.", &spec.txt["id"]);
        let addresses = spec.bind_ip.map_or_else(String::new, |ip| ip.to_string());
        let mut running = Self(Vec::with_capacity(spec.subtypes.len()));
        for subtype in &spec.subtypes {
            let daemon =
                ServiceDaemon::new().map_err(|error| RuntimeError::Discovery(error.to_string()))?;
            running.0.push((daemon, String::new()));
            let (daemon, fullname) = running.0.last_mut().expect("advertiser just inserted");
            let predicate =
                interface_predicate(spec.include.clone(), spec.exclude.clone(), spec.bind_ip);
            daemon
                .disable_interface(IfKind::All)
                .and_then(|()| daemon.enable_interface(IfKind::Predicate(predicate.clone())))
                .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
            let status = daemon
                .status()
                .map_err(|error| RuntimeError::Discovery(error.to_string()))?
                .recv_timeout(Duration::from_secs(1))
                .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
            let mdns_sd::DaemonStatus::Running(state) = status else {
                return Err(RuntimeError::Discovery("discovery: daemon stopped".into()));
            };
            super::require_browse_interfaces(state.enabled_intfs().iter().map(|interface| {
                interface.index() > 0
                    && [interface.ipv4(), interface.ipv6()]
                        .into_iter()
                        .flatten()
                        .any(|membership| membership.is_joined() && !membership.addrs().is_empty())
            }))?;
            let service = format!("{}._sub.{}", subtype, spec.service_type);
            let mut info = ServiceInfo::new(
                &service,
                &spec.name,
                &hostname,
                addresses.as_str(),
                spec.port,
                spec.txt.clone(),
            )
            .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
            info = info.enable_addr_auto();
            info.set_interfaces(vec![IfKind::Predicate(predicate)]);
            *fullname = info.get_fullname().to_owned();
            daemon
                .register(info)
                .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
        }
        Ok(running)
    }
}

impl Drop for RunningAdvertisement {
    fn drop(&mut self) {
        for (daemon, fullname) in &self.0 {
            if !fullname.is_empty()
                && let Ok(done) = daemon.unregister(fullname)
            {
                let _ = done.recv_timeout(Duration::from_secs(1));
            }
            if let Ok(done) = daemon.shutdown() {
                let _ = done.recv_timeout(Duration::from_secs(1));
            }
        }
    }
}

pub(crate) fn spawn(
    endpoint: SocketAddr,
    bound_config: Arc<Config>,
    config: Arc<RwLock<Arc<Config>>>,
    stop: CancellationToken,
    env: &Environment,
    changed: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()> {
    let state = state_directory(env);
    tokio::spawn(async move {
        let mut current: Option<(ServiceSpec, RunningAdvertisement)> = None;
        let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let snapshot = config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            match service_spec(&snapshot, endpoint, &bound_config, &state) {
                Ok(next) if current.as_ref().map(|(spec, _)| spec) != next.as_ref() => {
                    if let Some((_, old)) = current.take() {
                        drop(old);
                    }
                    if let Some(spec) = next {
                        match RunningAdvertisement::start(&spec) {
                            Ok(advertisement) => current = Some((spec, advertisement)),
                            Err(error) => {
                                tracing::warn!(%error, "discovery advertisement unavailable")
                            }
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "discovery advertisement configuration rejected");
                    if let Some((_, old)) = current.take() {
                        drop(old);
                    }
                }
                _ => {}
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = changed.notified() => {}
                _ = refresh.tick() => {}
            }
        }
        if let Some((_, advertisement)) = current {
            drop(advertisement);
        }
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn writable_state_directory_is_independent_of_auth_files() {
        let root = tempfile::tempdir().unwrap();
        let env = Environment(BTreeMap::from([(
            "WRITABLE_PATH".into(),
            root.path().to_string_lossy().into_owned(),
        )]));
        assert_eq!(state_directory(&env), root.path().join("discovery"));
        let state = state_directory(&env);
        let id = instance_id(&state).unwrap();
        assert_eq!(instance_id(&state).unwrap(), id);
    }
    use super::*;
    use std::collections::BTreeMap;

    fn config(directory: &Path) -> Config {
        let mut config = Config::parse_yaml(b"discovery:\n  enabled: true\n").unwrap();
        config.value["auth-dir"] = Value::String(directory.to_string_lossy().into_owned());
        config
    }

    #[test]
    fn service_spec_matches_cpa_defaults_and_tracks_bound_endpoint() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(directory.path());
        let spec = service_spec(
            &config,
            "0.0.0.0:8317".parse().unwrap(),
            &config,
            directory.path(),
        )
        .unwrap()
        .unwrap();
        assert!(spec.name.starts_with("CPA-"));
        assert_eq!(spec.service_type, "_ai-gateway._tcp.local.");
        assert_eq!(spec.port, 8317);
        assert_eq!(spec.subtypes, DEFAULT_SUBTYPES);
        assert_eq!(spec.txt["auth"], "1");
        assert_eq!(spec.txt["path"], "/");
        assert_eq!(spec.txt["product"], "cliproxyapi");
        assert_eq!(spec.txt["auth_type"], "api_key");
        assert_eq!(spec.txt["id"].len(), 4);
        assert_eq!(
            service_spec(
                &config,
                "127.0.0.1:8317".parse().unwrap(),
                &config,
                directory.path()
            )
            .unwrap(),
            None
        );
        let repeated = service_spec(
            &config,
            "192.0.2.8:9321".parse().unwrap(),
            &config,
            directory.path(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(repeated.port, 9321);
        assert_eq!(repeated.txt["id"], spec.txt["id"]);
    }

    #[test]
    fn config_controls_name_subtypes_auth_and_filters() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(directory.path());
        config.value["discovery"]["service-name"] = Value::String("Studio".into());
        config.value["discovery"]["subtypes"] = serde_json::json!(["responses", "_messages"]);
        config.value["discovery"]["auth-required"] = Value::Bool(false);
        config.value["discovery"]["interfaces"]["include"] = serde_json::json!(["en0"]);
        config.value["discovery"]["interfaces"]["exclude"] = serde_json::json!(["en1"]);
        let spec = service_spec(
            &config,
            "0.0.0.0:9000".parse().unwrap(),
            &config,
            directory.path(),
        )
        .unwrap()
        .unwrap();
        assert!(spec.name.starts_with("Studio-"));
        assert_eq!(spec.subtypes, ["_responses", "_messages"]);
        assert_eq!(spec.txt["auth"], "0");
        assert_eq!(spec.include, ["en0"]);
        assert_eq!(spec.exclude, ["en1"]);
        assert!(directory.path().join("instance_id").exists());
    }
    #[test]
    fn subtype_dns_names_are_unique_and_protocol_tokens_are_lowercase() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = config(directory.path());
        config.value["discovery"]["subtypes"] =
            serde_json::json!(["responses", "messages", "RESPONSES"]);
        let spec = service_spec(
            &config,
            "0.0.0.0:8317".parse().unwrap(),
            &config,
            directory.path(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(spec.subtypes, ["_responses", "_messages"]);
        assert_eq!(spec.txt["protocols"], "responses,messages");
    }

    #[test]
    fn reload_updates_discovery_but_preserves_listener_and_bind_policy() {
        let directory = tempfile::tempdir().unwrap();
        for (host, endpoint, tls) in [
            ("0.0.0.0", "0.0.0.0:9321", true),
            ("192.0.2.8", "192.0.2.8:9321", false),
        ] {
            let mut bound = config(directory.path());
            bound.value["host"] = Value::String(host.into());
            bound.value["port"] = serde_json::json!(0);
            bound.value["tls"]["enable"] = Value::Bool(tls);
            let endpoint = endpoint.parse().unwrap();
            let initial = service_spec(&bound, endpoint, &bound, directory.path())
                .unwrap()
                .unwrap();
            let mut reloaded = bound.clone();
            reloaded.value["host"] = Value::String("127.0.0.1".into());
            reloaded.value["port"] = serde_json::json!(9999);
            reloaded.value["tls"]["enable"] = Value::Bool(!tls);
            reloaded.value["discovery"]["service-name"] = Value::String("Reloaded".into());
            reloaded.value["discovery"]["subtypes"] = serde_json::json!(["responses"]);
            reloaded.value["discovery"]["auth-required"] = Value::Bool(false);
            reloaded.value["discovery"]["interfaces"]["include"] = serde_json::json!(["en1"]);
            reloaded.value["discovery"]["interfaces"]["exclude"] = serde_json::json!(["en0"]);
            let next = service_spec(&reloaded, endpoint, &bound, directory.path())
                .unwrap()
                .unwrap();
            assert_eq!(next.port, 9321);
            assert_eq!(next.bind_ip, initial.bind_ip);
            assert_eq!(next.txt["tls"], initial.txt["tls"]);
            assert_eq!(next.txt["id"], initial.txt["id"]);
            assert!(next.name.starts_with("Reloaded-"));
            assert_eq!(next.subtypes, ["_responses"]);
            assert_eq!(next.txt["auth"], "0");
            assert_eq!(next.include, ["en1"]);
            assert_eq!(next.exclude, ["en0"]);
            reloaded.value["discovery"]["enabled"] = Value::Bool(false);
            assert_eq!(
                service_spec(&reloaded, endpoint, &bound, directory.path()).unwrap(),
                None
            );
            reloaded.value["discovery"]["enabled"] = Value::Bool(true);
            assert_eq!(
                service_spec(&reloaded, endpoint, &bound, directory.path()).unwrap(),
                Some(next)
            );
        }
        for host in ["127.0.0.1", "localhost"] {
            let mut bound = config(directory.path());
            bound.value["host"] = Value::String(host.into());
            let reloaded = config(directory.path());
            let spec = service_spec(
                &reloaded,
                "0.0.0.0:9321".parse().unwrap(),
                &bound,
                directory.path(),
            );
            if host == "localhost" {
                assert!(spec.is_err());
            } else {
                assert_eq!(spec.unwrap(), None);
            }
        }
    }
}
