use super::{Result, RuntimeError};
use mdns_sd::{
    DaemonStatus, IfKind, IfPredicate, QuerySendError, ScopedIp, ScopedService, ServiceDaemon,
    ServiceEvent,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::IpAddr, sync::Arc, time::Duration};

pub const DEFAULT_SERVICE: &str = "_ai-gateway._tcp.local.";
pub(crate) mod advertiser;
#[path = "discovery/txt.rs"]
mod txt;
pub use txt::{TxtOptions, apply_txt_records, build_txt_records};
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DiscoveredService {
    pub instance_name: String,
    pub service_type: String,
    pub domain: String,
    pub host: String,
    pub port: u16,
    pub ipv4: Vec<IpAddr>,
    pub ipv6: Vec<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interface_index: Option<u32>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub ipv6_zones: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub path: String,
    pub tls: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub protocols: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub product: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub instance_id: String,
    pub auth_required: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub auth_methods: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub endpoints: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub node_role: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub version: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub raw_txt: BTreeMap<String, String>,
}
#[derive(Clone, Debug)]
pub struct DiscoveryOptions {
    pub timeout: Duration,
    pub service_type: String,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}
impl Default for DiscoveryOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(3),
            service_type: DEFAULT_SERVICE.into(),
            include: Vec::new(),
            exclude: Vec::new(),
        }
    }
}
fn err(error: mdns_sd::Error) -> RuntimeError {
    RuntimeError::Discovery(error.to_string())
}
struct BrowseQueryError<'a>(&'a QuerySendError);

impl std::fmt::Display for BrowseQueryError<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let error = self.0;
        f.write_str("discovery: send browse queries: write udp ")?;
        if let Some(local) = error.local_addr {
            write!(f, "{local}->")?;
        }
        // Go x/net WriteTo uses SendMsg and sets the multicast interface separately;
        // sendmsg and the unzoned destination are its diagnostic contract, not our sendto syscall.
        write!(
            f,
            "{}: sendmsg: ",
            std::net::SocketAddr::new(error.remote_addr.ip(), error.remote_addr.port())
        )?;
        if let Some(code) = error.error.raw_os_error() {
            #[cfg(unix)]
            {
                let mut message = [0u8; 1024];
                // strerror_r writes only to this call's buffer, unlike strerror's shared storage.
                if unsafe { libc::strerror_r(code, message.as_mut_ptr().cast(), message.len()) }
                    == 0
                {
                    if let Ok(message) = std::ffi::CStr::from_bytes_until_nul(&message) {
                        if let Ok(message) = message.to_str() {
                            let bytes = message.as_bytes();
                            // Go syscall/mkerrors.sh lowercases Bad, but preserves acronyms like STREAM.
                            if bytes.len() > 1
                                && bytes[0].is_ascii_uppercase()
                                && bytes[1].is_ascii_lowercase()
                            {
                                write!(f, "{}", char::from(bytes[0].to_ascii_lowercase()))?;
                                return f.write_str(&message[1..]);
                            }
                            return f.write_str(message);
                        }
                    }
                }
                return write!(f, "errno {code}");
            }
            #[cfg(windows)]
            {
                use windows_sys::Win32::System::Diagnostics::Debug::{
                    FORMAT_MESSAGE_ARGUMENT_ARRAY, FORMAT_MESSAGE_FROM_SYSTEM,
                    FORMAT_MESSAGE_IGNORE_INSERTS, FormatMessageW,
                };
                let mut message = [0u16; 300];
                for language in [0x0409, 0] {
                    // Match Go syscall.Errno.Error: English-US, then the system language.
                    let count = unsafe {
                        FormatMessageW(
                            FORMAT_MESSAGE_FROM_SYSTEM
                                | FORMAT_MESSAGE_ARGUMENT_ARRAY
                                | FORMAT_MESSAGE_IGNORE_INSERTS,
                            std::ptr::null(),
                            code as u32,
                            language,
                            message.as_mut_ptr(),
                            message.len() as u32,
                            std::ptr::null(),
                        )
                    } as usize;
                    if count > 0 && count <= message.len() {
                        let message = String::from_utf16_lossy(&message[..count]);
                        return f.write_str(message.trim_end_matches(['\r', '\n']));
                    }
                }
                return write!(f, "winapi error #{code}");
            }
        }
        std::fmt::Display::fmt(&error.error, f)
    }
}

pub(super) fn usable_address(ip: &IpAddr) -> bool {
    let ip = ip.to_canonical();
    !ip.is_loopback()
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && ip != std::net::Ipv4Addr::BROADCAST
}

fn finish_browse(
    services: Vec<DiscoveredService>,
    query_error: Option<Arc<QuerySendError>>,
) -> Result<Vec<DiscoveredService>> {
    if services.is_empty() {
        if let Some(error) = query_error {
            return Err(RuntimeError::Discovery(
                BrowseQueryError(&error).to_string(),
            ));
        }
    }
    Ok(services)
}
fn browse_query(value: &str) -> Result<(String, String)> {
    let value = value.trim();
    let value = value
        .strip_suffix('.')
        .unwrap_or(value)
        .to_ascii_lowercase();
    let value = if value.is_empty() {
        DEFAULT_SERVICE.trim_end_matches('.')
    } else {
        &value
    };
    let value = value.strip_suffix(".local").unwrap_or(value);
    let owner = match value.split_once(',') {
        Some((base, subtype)) => format!("{subtype}._sub.{base}"),
        None => value.to_owned(),
    };
    let base = if let Some((subtype, base)) = owner.split_once("._sub.") {
        let label = subtype.strip_prefix('_').unwrap_or_default();
        if label.is_empty()
            || label.len() > 62
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(RuntimeError::Discovery(
                "discovery: invalid browse subtype".into(),
            ));
        }
        base
    } else {
        owner.as_str()
    };
    let name = base
        .strip_suffix("._tcp")
        .and_then(|s| s.strip_prefix('_'))
        .unwrap_or_default();
    if name.is_empty()
        || name.len() > 15
        || name.starts_with('-')
        || name.ends_with('-')
        || name.contains("--")
        || !name.bytes().any(|b| b.is_ascii_alphabetic())
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(RuntimeError::Discovery(
            "discovery: invalid browse service".into(),
        ));
    }
    Ok((format!("{owner}.local."), base.to_owned()))
}

fn require_browse_interfaces(qualified: impl IntoIterator<Item = bool>) -> Result<()> {
    if qualified.into_iter().any(|joined| joined) {
        Ok(())
    } else {
        Err(RuntimeError::Discovery(
            "no qualified physical interfaces found for LAN discovery".into(),
        ))
    }
}

fn discovered_services(snapshot: Vec<ScopedService>, base: &str) -> Vec<DiscoveredService> {
    let mut found = BTreeMap::new();
    for scoped in snapshot {
        let info = scoped.service;
        let mut item = DiscoveredService {
            instance_name: mdns_sd::instance_name_unescaped(info.get_fullname()),
            service_type: base.to_owned(),
            domain: "local.".into(),
            host: info.get_hostname().into(),
            port: info.get_port(),
            interface_index: Some(scoped.interface.index),
            ..Default::default()
        };
        if item.port == 0 || !txt::apply_wire_txt(&mut item, &scoped.raw_txt) {
            continue;
        }
        let mut addresses = info
            .get_addresses()
            .iter()
            .map(ScopedIp::to_ip_addr)
            .filter(usable_address)
            .collect::<Vec<_>>();
        addresses.sort();
        addresses.dedup();
        for ip in addresses.into_iter().take(64) {
            match ip {
                IpAddr::V4(_) => item.ipv4.push(ip),
                IpAddr::V6(ip) => {
                    item.ipv6.push(IpAddr::V6(ip));
                    if ip.is_unicast_link_local() {
                        item.ipv6_zones
                            .insert(ip.to_string(), scoped.interface.name.clone());
                    }
                }
            }
        }
        if !item.ipv4.is_empty() || !item.ipv6.is_empty() {
            let key = (info.get_fullname().to_owned(), scoped.interface.index);
            if found.len() < 256 || found.contains_key(&key) {
                found.insert(key, item);
            }
        }
    }
    let mut services = found.into_values().collect::<Vec<_>>();
    services.sort_by(|left, right| {
        (
            left.product != "cliproxyapi",
            &left.instance_name,
            left.interface_index,
        )
            .cmp(&(
                right.product != "cliproxyapi",
                &right.instance_name,
                right.interface_index,
            ))
    });
    services
}
fn configure(daemon: &ServiceDaemon, options: &DiscoveryOptions) -> Result<()> {
    let include = options.include.clone();
    let exclude = options.exclude.clone();
    daemon.disable_interface(IfKind::All).map_err(err)?;
    daemon
        .enable_interface(IfKind::Predicate(IfPredicate::new(move |interface| {
            if !interface.is_oper_up()
                || interface.is_loopback()
                || interface.is_p2p()
                || interface.ip().is_unspecified()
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
                            .map_or_else(|| pattern == name, |prefix| name.starts_with(prefix))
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
                    "en", "eth", "em", "igb", "ix", "re", "wl", "wlan", "wifi", "wi-fi",
                    "ethernet", "bond",
                ]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        })))
        .map_err(err)?;
    Ok(())
}
pub fn browse(options: &DiscoveryOptions) -> Result<Vec<DiscoveredService>> {
    let (service, base) = browse_query(&options.service_type)?;
    let daemon = ServiceDaemon::new().map_err(err)?;
    let result = (|| {
        configure(&daemon, options)?;
        let status = daemon
            .status()
            .map_err(err)?
            .recv_timeout(Duration::from_secs(1))
            .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
        let DaemonStatus::Running(state) = status else {
            return Err(RuntimeError::Discovery("discovery: daemon stopped".into()));
        };
        require_browse_interfaces(state.enabled_intfs().iter().map(|interface| {
            interface.index() > 0
                && [interface.ipv4(), interface.ipv6()]
                    .into_iter()
                    .flatten()
                    .any(|membership| membership.is_joined() && !membership.addrs().is_empty())
        }))?;
        let receiver = daemon.browse(&service).map_err(err)?;
        let deadline = std::time::Instant::now()
            + options
                .timeout
                .clamp(Duration::from_millis(1), Duration::from_secs(60));
        let mut query_error = None;
        while let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) {
            match receiver.recv_timeout(remaining) {
                Ok(ServiceEvent::QueryError(error)) => query_error = Some(error),
                Ok(_) => {}
                Err(_) => break,
            }
        }
        // Resolve from current cache state, not historical events: withdrawals,
        // invalid updates and vanished interfaces must replace previous results.
        let snapshot = daemon
            .browse_snapshot(&service)
            .map_err(err)?
            .recv_timeout(Duration::from_secs(1))
            .map_err(|error| RuntimeError::Discovery(error.to_string()))?;
        daemon.stop_browse(&service).map_err(err)?;
        finish_browse(discovered_services(snapshot, &base), query_error)
    })();
    let shutdown = daemon.shutdown().map_err(err)?;
    let _ = shutdown.recv_timeout(Duration::from_secs(1));
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_failure_does_not_discard_discovered_services() {
        let directory = tempfile::tempdir().unwrap();
        let error = std::fs::metadata(directory.path().join("absent")).unwrap_err();
        let code = error.raw_os_error().unwrap();
        let failure = Arc::new(QuerySendError {
            error,
            local_addr: Some("[::]:15353".parse().unwrap()),
            remote_addr: "[ff02::fb%42]:25353".parse().unwrap(),
        });
        #[cfg(unix)]
        let message = "discovery: send browse queries: write udp [::]:15353->[ff02::fb]:25353: sendmsg: no such file or directory";
        #[cfg(windows)]
        let message = "discovery: send browse queries: write udp [::]:15353->[ff02::fb]:25353: sendmsg: The system cannot find the file specified.";
        assert_eq!(BrowseQueryError(&failure).to_string(), message);
        assert_eq!(failure.error.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(failure.error.raw_os_error(), Some(code));
        assert_eq!(failure.local_addr, Some("[::]:15353".parse().unwrap()));
        assert_eq!(
            failure.remote_addr,
            "[ff02::fb%42]:25353"
                .parse::<std::net::SocketAddr>()
                .unwrap()
        );
        assert_eq!(
            finish_browse(Vec::new(), Some(failure.clone()))
                .unwrap_err()
                .to_string(),
            message
        );
        let service = DiscoveredService {
            instance_name: "gateway".into(),
            ipv4: [
                "127.0.0.1",
                "0.0.0.0",
                "224.0.0.1",
                "255.255.255.255",
                "192.168.1.20",
            ]
            .map(|ip| ip.parse().unwrap())
            .into_iter()
            .filter(usable_address)
            .collect(),
            ipv6: [
                "::1",
                "::",
                "ff02::fb",
                "::ffff:127.0.0.1",
                "::ffff:224.0.0.1",
                "fe80::1",
            ]
            .map(|ip| ip.parse().unwrap())
            .into_iter()
            .filter(usable_address)
            .collect(),
            ..Default::default()
        };
        let result = finish_browse(vec![service.clone()], Some(failure)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].instance_name, service.instance_name);
        let wire = serde_json::to_value(&result[0]).unwrap();
        assert_eq!(wire["ipv4"], serde_json::json!(["192.168.1.20"]));
        assert_eq!(wire["ipv6"], serde_json::json!(["fe80::1"]));
    }
}

#[cfg(test)]
mod browse_tests {
    use super::*;
    use mdns_sd::ServiceInfo;

    fn scoped(records: &[String]) -> ScopedService {
        ScopedService {
            interface: mdns_sd::InterfaceId {
                name: "lan7".into(),
                index: 7,
            },
            raw_txt: records
                .iter()
                .flat_map(|record| {
                    std::iter::once(u8::try_from(record.len()).unwrap()).chain(record.bytes())
                })
                .collect(),
            service: ServiceInfo::new(
                DEFAULT_SERVICE,
                "Demo",
                "demo.local.",
                "192.0.2.10,fe80::10",
                8317,
                std::collections::HashMap::<String, String>::new(),
            )
            .unwrap()
            .as_resolved_service(),
        }
    }

    #[test]
    fn normalized_queries_keep_the_base_type_in_results() {
        for input in [
            "_responses._sub._ai-gateway._tcp",
            "_ai-gateway._tcp,_responses",
            "_RESPONSES._sub._ai-gateway._tcp.LOCAL.",
        ] {
            let (owner, base) = browse_query(input).unwrap();
            assert_eq!(owner, "_responses._sub._ai-gateway._tcp.local.");
            assert_eq!(base, "_ai-gateway._tcp");
            let result = discovered_services(
                vec![scoped(&build_txt_records(&TxtOptions::default()).unwrap())],
                &base,
            );
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].service_type, "_ai-gateway._tcp");
            assert_eq!(result[0].interface_index, Some(7));
            assert_eq!(result[0].ipv6_zones["fe80::10"], "lan7");
        }
        assert_eq!(
            browse_query("").unwrap(),
            (DEFAULT_SERVICE.into(), "_ai-gateway._tcp".into())
        );
    }

    #[test]
    fn current_snapshots_replace_invalid_metadata_and_unavailable_ports() {
        let records = build_txt_records(&TxtOptions::default()).unwrap();
        let good = scoped(&records);
        let mut changed = good.clone();
        changed.service.fullname = "Other._ai-gateway._tcp.local.".into();
        for (port, txt) in [
            (0, records.clone()),
            (
                8317,
                vec![
                    "txtvers=1".into(),
                    "path=/".into(),
                    "tls=0".into(),
                    "auth=invalid".into(),
                ],
            ),
        ] {
            changed.service.port = port;
            changed.raw_txt = scoped(&txt).raw_txt;
            let current =
                discovered_services(vec![good.clone(), changed.clone()], "_ai-gateway._tcp");
            assert_eq!(current.len(), 1);
            assert_eq!(current[0].instance_name, "Demo");
        }
        changed.service.port = 8443;
        changed.raw_txt = good.raw_txt.clone();
        let current = discovered_services(vec![good, changed], "_ai-gateway._tcp");
        assert_eq!(current.len(), 2);
        assert_eq!(current[1].port, 8443);
    }

    #[test]
    fn original_txt_strings_control_browse_admission_before_deduplication() {
        let required = ["txtvers=1", "path=/", "tls=0", "auth=1"]
            .map(str::to_owned)
            .to_vec();
        let good = scoped(&required);
        for extra in [
            vec![format!("x={}", "a".repeat(199)); 2],
            vec!["x=".into(); 61],
        ] {
            let mut records = required.clone();
            records.extend(extra);
            let mut oversized = scoped(&records);
            oversized.service.fullname = "Other._ai-gateway._tcp.local.".into();
            let current =
                discovered_services(vec![good.clone(), oversized.clone()], "_ai-gateway._tcp");
            assert_eq!(current.len(), 1);
            records.truncate(required.len() + 1);
            oversized.raw_txt = scoped(&records).raw_txt;
            assert_eq!(
                discovered_services(vec![good.clone(), oversized], "_ai-gateway._tcp").len(),
                2
            );
        }
    }

    #[test]
    fn browse_interface_selection_becomes_ready_after_a_qualified_join() {
        let before = require_browse_interfaces([false, false]).unwrap_err();
        assert_eq!(
            before.to_string(),
            "no qualified physical interfaces found for LAN discovery"
        );
        require_browse_interfaces([false, true]).unwrap();
    }
}
