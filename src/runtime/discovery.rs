use super::{Result, RuntimeError};
use mdns_sd::{IfKind, IfPredicate, QuerySendError, ScopedIp, ServiceDaemon, ServiceEvent, ServiceInfo};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::IpAddr, sync::Arc, time::Duration};

pub const DEFAULT_SERVICE: &str = "_ai-gateway._tcp.local.";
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
                if unsafe { libc::strerror_r(code, message.as_mut_ptr().cast(), message.len()) } == 0 {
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

fn finish_browse(
    services: Vec<DiscoveredService>,
    query_error: Option<Arc<QuerySendError>>,
) -> Result<Vec<DiscoveredService>> {
    if services.is_empty() {
        if let Some(error) = query_error {
            return Err(RuntimeError::Discovery(BrowseQueryError(&error).to_string()));
        }
    }
    Ok(services)
}
fn service_type(value: &str) -> String {
    let value = value.trim().trim_end_matches('.');
    if value.is_empty() {
        DEFAULT_SERVICE.into()
    } else if value.ends_with(".local") {
        format!("{value}.")
    } else {
        format!("{value}.local.")
    }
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
    let daemon = ServiceDaemon::new().map_err(err)?;
    let result = (|| {
        configure(&daemon, options)?;
        let service = service_type(&options.service_type);
        let receiver = daemon.browse(&service).map_err(err)?;
        let deadline = std::time::Instant::now()
            + options
                .timeout
                .clamp(Duration::from_millis(1), Duration::from_secs(60));
        let mut found: BTreeMap<(String, u32), DiscoveredService> = BTreeMap::new();
        let mut query_error = None;
        while let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) {
            match receiver.recv_timeout(remaining) {
                Ok(ServiceEvent::ServiceResolved(info)) => {
                    let records = info
                        .get_properties()
                        .iter()
                        .map(|property| format!("{}={}", property.key(), property.val_str()))
                        .collect::<Vec<_>>();
                    let full = info.get_fullname().to_owned();
                    let instance = mdns_sd::instance_name_unescaped(&full);
                    let mut groups: BTreeMap<u32, (Vec<IpAddr>, BTreeMap<String, String>)> =
                        BTreeMap::new();
                    for address in info.get_addresses().iter().take(64) {
                        match address {
                            ScopedIp::V4(ip) => {
                                for interface in ip.interface_ids() {
                                    groups
                                        .entry(interface.index)
                                        .or_default()
                                        .0
                                        .push(IpAddr::V4(*ip.addr()));
                                }
                            }
                            ScopedIp::V6(ip) => {
                                let interface = ip.scope_id();
                                let group = groups.entry(interface.index).or_default();
                                group.0.push(IpAddr::V6(*ip.addr()));
                                if ip.addr().is_unicast_link_local() {
                                    group
                                        .1
                                        .insert(ip.addr().to_string(), interface.name.clone());
                                }
                            }
                            _ => {}
                        }
                    }
                    for (index, (mut ips, zones)) in groups {
                        ips.sort();
                        ips.dedup();
                        let mut item = DiscoveredService {
                            instance_name: instance.clone(),
                            service_type: service.trim_end_matches(".local.").into(),
                            domain: "local.".into(),
                            host: info.get_hostname().into(),
                            port: info.get_port(),
                            ipv4: ips.iter().copied().filter(IpAddr::is_ipv4).collect(),
                            ipv6: ips.iter().copied().filter(IpAddr::is_ipv6).collect(),
                            interface_index: (index > 0).then_some(index),
                            ipv6_zones: zones,
                            ..Default::default()
                        };
                        if apply_txt_records(&mut item, &records)
                            && (found.len() < 256 || found.contains_key(&(full.clone(), index)))
                        {
                            found.insert((full.clone(), index), item);
                        }
                    }
                }
                Ok(ServiceEvent::QueryError(error)) => query_error = Some(error),
                Ok(_) => {}
                Err(_) => break,
            }
        }
        daemon.stop_browse(&service).map_err(err)?;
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
        finish_browse(services, query_error)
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
        assert_eq!(failure.remote_addr, "[ff02::fb%42]:25353".parse::<std::net::SocketAddr>().unwrap());
        assert_eq!(
            finish_browse(Vec::new(), Some(failure.clone())).unwrap_err().to_string(),
            message
        );
        let service = DiscoveredService {
            instance_name: "gateway".into(),
            ..Default::default()
        };
        let result = finish_browse(vec![service.clone()], Some(failure)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].instance_name, service.instance_name);
    }
}
pub struct Advertisement {
    daemon: ServiceDaemon,
    fullname: String,
}
impl Advertisement {
    pub fn start(
        instance: &str,
        hostname: &str,
        port: u16,
        addresses: &[IpAddr],
        txt: BTreeMap<String, String>,
        options: &DiscoveryOptions,
    ) -> Result<Self> {
        let daemon = ServiceDaemon::new().map_err(err)?;
        configure(&daemon, options)?;
        let service = service_type(&options.service_type);
        let addresses = addresses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let txt: std::collections::HashMap<_, _> = txt.into_iter().collect();
        let info = ServiceInfo::new(&service, instance, hostname, addresses.as_str(), port, txt)
            .map_err(err)?;
        let fullname = info.get_fullname().into();
        daemon.register(info).map_err(err)?;
        Ok(Self { daemon, fullname })
    }
    pub fn stop(self) -> Result<()> {
        let result = self.daemon.unregister(&self.fullname).map_err(err)?;
        let _ = result.recv_timeout(Duration::from_secs(1));
        let done = self.daemon.shutdown().map_err(err)?;
        let _ = done.recv_timeout(Duration::from_secs(1));
        Ok(())
    }
}
