use super::{Result, RuntimeError};
use mdns_sd::{IfKind, IfPredicate, ScopedIp, ServiceDaemon, ServiceEvent, ServiceInfo};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::IpAddr, time::Duration};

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
    RuntimeError::Storage(error.to_string())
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
        let mut found = BTreeMap::new();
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
        Ok(services)
    })();
    let shutdown = daemon.shutdown().map_err(err)?;
    let _ = shutdown.recv_timeout(Duration::from_secs(1));
    result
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
