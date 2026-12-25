//! A cache for DNS records.
//!
//! This is an internal implementation, not visible to the public API.

#[cfg(feature = "logging")]
use crate::log::{debug, trace};
use crate::{
    ResolvedService, ScopedIp, ScopedService,
    dns_parser::{
        CLASS_IN, DnsAddress, DnsPointer, DnsRecordBox, DnsRecordExt, DnsSrv, DnsTxt,
        EscapedLabels, InterfaceId, RRType,
    },
    service_info::{MyIntf, split_sub_domain},
};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    ops::BitOr,
    time::{Duration, Instant},
};

const CACHE_RECORD_LIMIT: usize = 256 * (64 + 4);
const CACHE_BYTE_LIMIT: usize = 4 << 20;
const INSTANCE_LIMIT: usize = 256;
const HOST_ADDRESS_LIMIT: usize = 64;

fn browse_instance(name: &str, service: &str) -> bool {
    let mut labels = EscapedLabels::new(name);
    if !labels.next().is_some_and(|label| !label.is_empty()) {
        return false;
    }
    let base = service
        .as_bytes()
        .windows(6)
        .position(|part| part.eq_ignore_ascii_case(b"._sub."))
        .map_or(service, |offset| &service[offset + 6..]);
    labels.rest().strip_prefix('.').is_some_and(|suffix| {
        suffix
            .trim_end_matches('.')
            .eq_ignore_ascii_case(base.trim_end_matches('.'))
    })
}

fn valid_browse_host(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

/// Validate before goodbyes, cache flushes, or cache allocation can change state.
pub(crate) fn admissible_browse_record(record: &dyn DnsRecordExt, browse: &str) -> bool {
    if record.get_class() != CLASS_IN {
        return false;
    }
    match record.get_type() {
        RRType::PTR => record
            .any()
            .downcast_ref::<DnsPointer>()
            .is_some_and(|ptr| {
                record.get_name().eq_ignore_ascii_case(browse)
                    && browse_instance(ptr.alias(), browse)
            }),
        RRType::SRV => record.any().downcast_ref::<DnsSrv>().is_some_and(|srv| {
            browse_instance(record.get_name(), browse)
                && (srv.host() == "." || valid_browse_host(srv.host()))
        }),
        RRType::TXT => record.any().downcast_ref::<DnsTxt>().is_some_and(|txt| {
            browse_instance(record.get_name(), browse) && txt.valid_browse_wire()
        }),
        RRType::A | RRType::AAAA => {
            valid_browse_host(record.get_name())
                && record
                    .any()
                    .downcast_ref::<DnsAddress>()
                    .is_some_and(|addr| match (record.get_type(), addr.ip()) {
                        (RRType::A, std::net::IpAddr::V4(_)) => true,
                        (RRType::AAAA, std::net::IpAddr::V6(ip)) => ip.to_ipv4_mapped().is_none(),
                        _ => false,
                    })
        }
        _ => false,
    }
}

pub(crate) fn admissible_record(record: &dyn DnsRecordExt) -> bool {
    let browse = if record.get_type() == RRType::PTR {
        record.get_name()
    } else {
        let mut labels = EscapedLabels::new(record.get_name());
        labels.next();
        labels.rest().strip_prefix('.').unwrap_or("")
    };
    admissible_browse_record(record, browse)
}

struct PresentationSize(usize);

impl std::fmt::Write for PresentationSize {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.0 += value.len();
        Ok(())
    }
}

fn record_size(record: &dyn DnsRecordExt) -> usize {
    // CPA budgets its canonical, TTL-zero IN presentation plus name and entry overhead.
    let name_size = |name: &str| {
        let mut bytes = name.bytes().peekable();
        let mut size = 0;
        while let Some(byte) = bytes.next() {
            if byte == b'\\' && matches!(bytes.peek(), Some(b'.' | b'\\')) {
                bytes.next();
                size += 2;
            } else {
                size += match byte {
                    b' '..=b'~' => {
                        1 + usize::from(matches!(
                            byte,
                            b' ' | b'\'' | b'@' | b';' | b'(' | b')' | b'"' | b'\\'
                        ))
                    }
                    _ => 4,
                };
            }
        }
        size
    };
    let digits = |value: u16| {
        if value == 0 {
            1
        } else {
            value.ilog10() as usize + 1
        }
    };
    let (kind_len, data_len) = match record.get_type() {
        RRType::PTR => (
            3,
            name_size(record.any().downcast_ref::<DnsPointer>().unwrap().alias()),
        ),
        RRType::SRV => {
            let srv = record.any().downcast_ref::<DnsSrv>().unwrap();
            (
                3,
                digits(srv.priority)
                    + digits(srv.weight)
                    + digits(srv.port())
                    + 3
                    + name_size(srv.host()),
            )
        }
        RRType::TXT => {
            let txt = record.any().downcast_ref::<DnsTxt>().unwrap();
            let mut text = txt.text();
            let mut size = 0;
            while let Some((&len, rest)) = text.split_first() {
                let (value, rest) = rest.split_at(usize::from(len));
                size += usize::from(size != 0)
                    + 2
                    + value
                        .iter()
                        .map(|byte| match byte {
                            b'"' | b'\\' => 2,
                            b' '..=b'~' => 1,
                            _ => 4,
                        })
                        .sum::<usize>();
                text = rest;
            }
            (3, size)
        }
        RRType::A | RRType::AAAA => {
            let ip = record.any().downcast_ref::<DnsAddress>().unwrap().ip();
            use std::fmt::Write;
            let mut size = PresentationSize(0);
            write!(&mut size, "{ip}").unwrap();
            (if ip.is_ipv4() { 1 } else { 4 }, size.0)
        }
        _ => unreachable!("only admitted records have a cache size"),
    };
    2 * name_size(record.get_name()) + 7 + kind_len + data_len + 64
}

/// Bitflags-style type for filtering by IP version.
#[derive(Clone, Copy)]
pub(crate) struct IpType(u8);

impl IpType {
    pub const V4: Self = Self(0b01);
    pub const V6: Self = Self(0b10);
    pub const BOTH: Self = Self(0b11);

    fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitOr for IpType {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

/// The result of removing records on a specific interface.
pub(crate) struct IntfRemovalResult {
    /// Map of ty_domain -> set of fully removed instance names (PTR gone).
    pub(crate) removed_instances: HashMap<String, HashSet<String>>,
    /// Set of instance names that lost records but still have PTR entries.
    pub(crate) modified_instances: HashSet<String>,
}

/// Associate a DnsRecord with the interface it was received on.
pub(crate) struct DnsRecordIntf {
    pub(crate) record: DnsRecordBox,
    pub(crate) src_intf: InterfaceId,
    size: usize,
    serial: u64,
    flushed: bool,
}

fn cache_name(name: &str) -> Cow<'_, str> {
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    }
}

fn latest_on_link<'a>(
    records: Option<&'a Vec<DnsRecordIntf>>,
    interface: &InterfaceId,
    now: Instant,
) -> Option<&'a DnsRecordIntf> {
    records
        .into_iter()
        .flatten()
        .filter(|r| &r.src_intf == interface && !r.record.get_record().is_expired(now))
        .max_by_key(|r| r.serial)
}

/// A cache for all types of DNS records.
pub(crate) struct DnsCache {
    /// DnsPointer records indexed by ty_domain
    ptr: HashMap<String, Vec<DnsRecordIntf>>,

    /// DnsSrv records indexed by the fullname of an instance
    srv: HashMap<String, Vec<DnsRecordIntf>>,

    /// DnsTxt records indexed by the fullname of an instance
    txt: HashMap<String, Vec<DnsRecordIntf>>,

    /// DnsAddr records indexed by the hostname in lowercase.
    addr: HashMap<String, Vec<DnsRecordIntf>>,

    /// A reverse lookup table from "instance fullname" to "subtype PTR name"
    subtype: HashMap<String, String>,

    /// Negative responses:
    /// A map from "instance fullname" to DnsNSec.
    nsec: HashMap<String, Vec<DnsRecordIntf>>,
    serial: u64,
}

impl DnsCache {
    pub(crate) fn new() -> Self {
        Self {
            ptr: HashMap::new(),
            srv: HashMap::new(),
            txt: HashMap::new(),
            addr: HashMap::new(),
            subtype: HashMap::new(),
            nsec: HashMap::new(),
            serial: 0,
        }
    }

    pub(crate) fn all_ptr(&self) -> &HashMap<String, Vec<DnsRecordIntf>> {
        &self.ptr
    }

    /// Count all PTR records in the cache.
    pub(crate) fn ptr_count(&self) -> usize {
        self.ptr.values().map(|v| v.len()).sum()
    }

    pub(crate) fn srv_count(&self) -> usize {
        self.srv.values().map(|v| v.len()).sum()
    }

    pub(crate) fn txt_count(&self) -> usize {
        self.txt.values().map(|v| v.len()).sum()
    }

    pub(crate) fn addr_count(&self) -> usize {
        self.addr.values().map(|v| v.len()).sum()
    }

    pub(crate) fn nsec_count(&self) -> usize {
        self.nsec.values().map(|v| v.len()).sum()
    }

    pub(crate) fn subtype_count(&self) -> usize {
        self.subtype.len()
    }

    pub(crate) fn get_ptr(&self, ty_domain: &str) -> Option<&Vec<DnsRecordIntf>> {
        self.ptr.get(cache_name(ty_domain).as_ref())
    }

    pub(crate) fn get_srv(&self, fullname: &str) -> Option<&Vec<DnsRecordIntf>> {
        self.srv.get(cache_name(fullname).as_ref())
    }

    pub(crate) fn get_txt(&self, fullname: &str) -> Option<&Vec<DnsRecordIntf>> {
        self.txt.get(cache_name(fullname).as_ref())
    }

    pub(crate) fn get_addr(&self, hostname: &str) -> Option<&Vec<DnsRecordIntf>> {
        self.addr.get(cache_name(hostname).as_ref())
    }

    /// Resolve each PTR exclusively from records received on the same link.
    pub(crate) fn browse_snapshot(&self, ty_domain: &str, now: Instant) -> Vec<ScopedService> {
        let mut services = Vec::new();
        for ptr in self.get_ptr(ty_domain).into_iter().flatten() {
            if ptr.record.get_record().is_expired(now) {
                continue;
            }
            let Some(pointer) = ptr.record.any().downcast_ref::<DnsPointer>() else {
                continue;
            };
            let fullname = pointer.alias();
            let Some(srv) = latest_on_link(self.get_srv(fullname), &ptr.src_intf, now)
                .and_then(|r| r.record.any().downcast_ref::<DnsSrv>())
            else {
                continue;
            };
            let Some(txt) = latest_on_link(self.get_txt(fullname), &ptr.src_intf, now)
                .and_then(|r| r.record.any().downcast_ref::<DnsTxt>())
            else {
                continue;
            };
            if srv.port() == 0 || srv.host() == "." {
                continue;
            }
            let addresses = self
                .get_addr(srv.host())
                .into_iter()
                .flatten()
                .filter(|r| r.src_intf == ptr.src_intf && !r.record.get_record().is_expired(now))
                .filter_map(|r| r.record.any().downcast_ref::<DnsAddress>())
                .map(DnsAddress::address)
                .collect();
            let (base, subtype) = split_sub_domain(ty_domain);
            let service = ResolvedService {
                ty_domain: base.to_owned(),
                sub_ty_domain: subtype.map(str::to_owned),
                fullname: fullname.to_owned(),
                host: srv.host().to_owned(),
                port: srv.port(),
                addresses,
                txt_properties: txt.text().into(),
            };
            if service.is_valid() {
                services.push(ScopedService {
                    interface: ptr.src_intf.clone(),
                    raw_txt: txt.text().to_vec(),
                    service,
                });
            }
        }
        services
    }

    /// Missing dependencies are checked per receiving link, even if another
    /// link has already resolved the same instance name.
    pub(crate) fn missing_service_queries<'a>(
        &'a self,
        instance: &'a str,
        now: Instant,
    ) -> Vec<(u32, &'a str, RRType)> {
        let mut queries = Vec::new();
        for ptr in self.ptr.values().flatten() {
            let Some(pointer) = ptr.record.any().downcast_ref::<DnsPointer>() else {
                continue;
            };
            if !pointer.alias().eq_ignore_ascii_case(instance)
                || ptr.record.get_record().is_expired(now)
            {
                continue;
            }
            if latest_on_link(self.get_txt(instance), &ptr.src_intf, now).is_none() {
                queries.push((ptr.src_intf.index, instance, RRType::TXT));
            }
            let Some(srv) = latest_on_link(self.get_srv(instance), &ptr.src_intf, now)
                .and_then(|r| r.record.any().downcast_ref::<DnsSrv>())
            else {
                queries.push((ptr.src_intf.index, instance, RRType::SRV));
                continue;
            };
            if srv.host() != "." {
                for kind in [RRType::A, RRType::AAAA] {
                    let present = self.get_addr(srv.host()).into_iter().flatten().any(|r| {
                        r.src_intf == ptr.src_intf
                            && r.record.get_type() == kind
                            && !r.record.get_record().is_expired(now)
                    });
                    if !present {
                        queries.push((ptr.src_intf.index, srv.host(), kind));
                    }
                }
            }
        }
        queries.sort_unstable();
        queries.dedup();
        queries
    }

    /// A reverse lookup table from "instance fullname" to "subtype PTR name"
    pub(crate) fn get_subtype(&self, fullname: &str) -> Option<&String> {
        self.subtype.get(cache_name(fullname).as_ref())
    }

    /// Returns the list of instances that has `host` as its hostname.
    pub(crate) fn get_instances_on_host(&self, host: &str) -> Vec<String> {
        self.srv
            .iter()
            .filter_map(|(instance, srv_list)| {
                srv_list
                    .iter()
                    .any(|item| {
                        item.record
                            .any()
                            .downcast_ref::<DnsSrv>()
                            .is_some_and(|srv| srv.host().eq_ignore_ascii_case(host))
                    })
                    .then(|| instance.clone())
            })
            .collect()
    }

    /// Returns a hashmap of hostnames and their addresses for a given `host`.
    ///
    /// Note that the keys in the returned HashMap are the same hostname, with different cases
    /// of letters (e.g. "example.local.", "Example.local.", "EXAMPLE.local.").
    pub(crate) fn get_addresses_for_host(&self, host: &str) -> HashMap<String, HashSet<ScopedIp>> {
        let hostname_lower = cache_name(host);
        let mut result = HashMap::new();

        if let Some(records) = self.addr.get(hostname_lower.as_ref()) {
            for record in records {
                if let Some(dns_addr) = record.record.any().downcast_ref::<DnsAddress>() {
                    let record_name = record.record.get_name().to_string();
                    let address = dns_addr.address();

                    // Use the entry API to insert or update the HashSet for the record_name
                    result
                        .entry(record_name)
                        .or_insert_with(HashSet::new)
                        .insert(address);
                }
            }
        }

        result
    }

    /// Returns a list of resource records (name, rr_type) that need to be queried in order to
    /// verify the `instance`.
    ///
    /// If `expire_at` is not None, the resource records' expire time will be updated.
    pub(crate) fn service_verify_queries(
        &mut self,
        instance: &str,
        expire_at: Option<Instant>,
    ) -> Vec<(String, RRType)> {
        let Some(srv_vec) = self.srv.get_mut(cache_name(instance).as_ref()) else {
            return Vec::new();
        };

        let mut query_vec = vec![(instance.to_string(), RRType::SRV)];

        for srv in srv_vec {
            if let Some(new_expire) = expire_at {
                srv.record.set_expire_sooner(new_expire);
            }

            let Some(srv_record) = srv.record.any().downcast_ref::<DnsSrv>() else {
                continue;
            };

            // Will verify addresses for the hostname.
            query_vec.push((srv_record.host().to_string(), RRType::A));
            query_vec.push((srv_record.host().to_string(), RRType::AAAA));

            if let Some(new_expire) = expire_at {
                if let Some(addrs) = self.addr.get_mut(cache_name(srv_record.host()).as_ref()) {
                    for addr in addrs {
                        addr.record.set_expire_sooner(new_expire);
                    }
                }
            }
        }

        query_vec
    }

    /// Flush the whole admitted packet first so split RRsets and packet members survive together.
    pub(crate) fn prepare_response(&mut self, records: &[DnsRecordBox], index: u32, now: Instant) {
        for map in [
            &mut self.ptr,
            &mut self.srv,
            &mut self.txt,
            &mut self.addr,
            &mut self.nsec,
        ] {
            map.retain(|_, cached| {
                cached.retain_mut(|old| {
                    old.flushed = false;
                    if old.record.get_record().is_expired(now) {
                        return false;
                    }
                    let flush = old.src_intf.index == index
                        && now.saturating_duration_since(old.record.get_created())
                            >= Duration::from_secs(1)
                        && records.iter().any(|new| {
                            !new.get_record().is_goodbye()
                                && admissible_record(new.as_ref())
                                && new.get_cache_flush()
                                && new.get_type() != RRType::PTR
                                && new.get_type() == old.record.get_type()
                                && new.get_class() == old.record.get_class()
                                && new.get_name().eq_ignore_ascii_case(old.record.get_name())
                        })
                        && !records.iter().any(|new| {
                            !new.get_record().is_goodbye() && old.record.matches(new.as_ref())
                        });
                    if flush {
                        old.flushed = true;
                        old.record.set_expire_sooner(now + Duration::from_secs(1));
                    }
                    true
                });
                !cached.is_empty()
            });
        }
        let ptr = &self.ptr;
        self.subtype.retain(|instance, _| {
            ptr.values().flatten().any(|r| {
                r.record
                    .any()
                    .downcast_ref::<DnsPointer>()
                    .is_some_and(|ptr| ptr.alias().eq_ignore_ascii_case(instance))
            })
        });
    }

    fn evict_flushed(&mut self, index: Option<u32>, name: &str, addresses_only: bool) -> bool {
        let oldest = [&self.ptr, &self.srv, &self.txt, &self.addr, &self.nsec]
            .iter()
            .flat_map(|map| map.values().flatten())
            .filter(|r| {
                r.flushed
                    && index.map_or(true, |index| r.src_intf.index == index)
                    && (!addresses_only
                        || (matches!(r.record.get_type(), RRType::A | RRType::AAAA)
                            && r.record.get_name().eq_ignore_ascii_case(name)))
            })
            .map(|r| r.serial)
            .min();
        let Some(oldest) = oldest else {
            return false;
        };
        for map in [
            &mut self.ptr,
            &mut self.srv,
            &mut self.txt,
            &mut self.addr,
            &mut self.nsec,
        ]
        .iter_mut()
        {
            map.retain(|_, records| {
                records.retain(|r| r.serial != oldest);
                !records.is_empty()
            });
        }
        true
    }

    fn cache_usage(&self) -> (usize, usize) {
        [&self.ptr, &self.srv, &self.txt, &self.addr, &self.nsec]
            .iter()
            .flat_map(|map| map.values().flatten())
            .fold((0, 0), |(count, bytes), r| (count + 1, bytes + r.size))
    }

    pub(crate) fn next_timer(&self, now: Instant) -> Option<Instant> {
        [&self.ptr, &self.srv, &self.txt, &self.addr, &self.nsec]
            .iter()
            .flat_map(|map| map.values().flatten())
            .flat_map(|r| {
                [
                    r.record.get_expire(),
                    r.record.get_record().get_refresh_time(),
                ]
            })
            .filter(|time| *time > now)
            .min()
    }

    /// Update a DNSRecord TTL if already exists, otherwise insert a new record.
    ///
    /// Returns `None` if `incoming` is invalid / unrecognized, otherwise returns
    /// (a new record, true) or (existing record with TTL updated, false).
    pub(crate) fn add_or_update(
        &mut self,
        intf: &MyIntf,
        incoming: DnsRecordBox,
        is_for_us: bool,
    ) -> Option<(&DnsRecordIntf, bool)> {
        if !admissible_record(incoming.as_ref()) {
            return None;
        }
        let entry_name = incoming.get_name().to_ascii_lowercase();

        // A goodbye only shortens an existing record; it is not a new observation.
        if incoming.get_record().is_goodbye() {
            let records = match incoming.get_type() {
                RRType::PTR => self.ptr.get_mut(&entry_name),
                RRType::SRV => self.srv.get_mut(&entry_name),
                RRType::TXT => self.txt.get_mut(&entry_name),
                RRType::A | RRType::AAAA => self.addr.get_mut(&entry_name),
                RRType::NSEC => self.nsec.get_mut(&entry_name),
                _ => None,
            }?;
            let record = records
                .iter_mut()
                .find(|r| r.src_intf.index == intf.index && r.record.matches(incoming.as_ref()))?;
            record
                .record
                .set_expire_sooner(incoming.get_created() + Duration::from_secs(1));
            return Some((record, false));
        }

        let size = record_size(incoming.as_ref());

        // Look up the existing records without creating an entry yet.
        let empty_records = match incoming.get_type() {
            RRType::PTR => self.ptr.get(&entry_name),
            RRType::SRV => self.srv.get(&entry_name),
            RRType::TXT => self.txt.get(&entry_name),
            RRType::A | RRType::AAAA => self.addr.get(&entry_name),
            RRType::NSEC => self.nsec.get(&entry_name),
            _ => return None,
        }
        .map_or(true, |records| records.is_empty());

        // No existing records for this name and type, and not for us.
        //
        // `is_for_us` is heuristic per message, not per record. We never grow the cache for
        // records nobody asked for, but always keep what's already there coherent.
        if empty_records && !is_for_us {
            trace!(
                "add_or_update: dropping new record not for us: {} (type {:?})",
                incoming.get_name(),
                incoming.get_type()
            );
            return None;
        }

        let existing = match incoming.get_type() {
            RRType::PTR => self.ptr.get(&entry_name),
            RRType::SRV => self.srv.get(&entry_name),
            RRType::TXT => self.txt.get(&entry_name),
            RRType::A | RRType::AAAA => self.addr.get(&entry_name),
            _ => None,
        };
        let exists = existing
            .into_iter()
            .flatten()
            .any(|r| r.src_intf.index == intf.index && r.record.matches(incoming.as_ref()));
        if !exists {
            loop {
                let (count, bytes) = self.cache_usage();
                if count < CACHE_RECORD_LIMIT && bytes + size <= CACHE_BYTE_LIMIT {
                    break;
                }
                if !self.evict_flushed(None, "", false) {
                    return None;
                }
            }
            let instance = incoming
                .any()
                .downcast_ref::<DnsPointer>()
                .map(DnsPointer::alias)
                .or_else(|| {
                    matches!(incoming.get_type(), RRType::SRV | RRType::TXT)
                        .then_some(incoming.get_name())
                });
            if let Some(instance) = instance {
                let mut instances = HashSet::new();
                for r in self
                    .ptr
                    .values()
                    .flatten()
                    .chain(self.srv.values().flatten())
                    .chain(self.txt.values().flatten())
                {
                    let name = r
                        .record
                        .any()
                        .downcast_ref::<DnsPointer>()
                        .map_or(r.record.get_name(), DnsPointer::alias);
                    instances.insert((r.src_intf.index, cache_name(name)));
                }
                if instances.len() >= INSTANCE_LIMIT
                    && !instances.contains(&(intf.index, cache_name(instance)))
                {
                    return None;
                }
            }
            if matches!(incoming.get_type(), RRType::A | RRType::AAAA) {
                while self
                    .addr
                    .get(&entry_name)
                    .into_iter()
                    .flatten()
                    .filter(|r| r.src_intf.index == intf.index)
                    .count()
                    >= HOST_ADDRESS_LIMIT
                {
                    if !self.evict_flushed(Some(intf.index), &entry_name, true) {
                        return None;
                    }
                }
            }
        }
        if incoming.get_type() == RRType::PTR && is_for_us {
            let (_, subtype) = split_sub_domain(&entry_name);
            if let (Some(subtype), Some(ptr)) =
                (subtype, incoming.any().downcast_ref::<DnsPointer>())
            {
                self.subtype
                    .entry(cache_name(ptr.alias()).into_owned())
                    .or_insert_with(|| subtype.to_owned());
            }
        }
        self.serial += 1;
        let serial = self.serial;

        // We want to process this `incoming`. For convenience, repeats the lookup
        // above but doing `entry().or_default()` to create an empty Vec as needed.
        let record_vec = match incoming.get_type() {
            RRType::PTR => self.ptr.entry(entry_name).or_default(),
            RRType::SRV => self.srv.entry(entry_name).or_default(),
            RRType::TXT => self.txt.entry(entry_name).or_default(),
            RRType::A | RRType::AAAA => self.addr.entry(entry_name).or_default(),
            RRType::NSEC => self.nsec.entry(entry_name).or_default(),
            _ => return None,
        };

        // update TTL for existing record or create a new record.
        let (idx, updated) =
            match record_vec.iter_mut().enumerate().find(|(_idx, r)| {
                r.src_intf.index == intf.index && r.record.matches(incoming.as_ref())
            }) {
                Some((i, r)) => {
                    r.record.reset_ttl(incoming.as_ref());
                    r.serial = serial;
                    r.flushed = false;
                    (i, false)
                }
                None => {
                    if matches!(incoming.get_type(), RRType::SRV | RRType::TXT)
                        && record_vec
                            .iter()
                            .filter(|r| r.src_intf.index == intf.index)
                            .count()
                            >= 2
                    {
                        let oldest = record_vec
                            .iter()
                            .enumerate()
                            .filter(|(_, r)| r.src_intf.index == intf.index)
                            .min_by_key(|(_, r)| r.serial)
                            .map(|(i, _)| i)
                            .unwrap();
                        record_vec.remove(oldest);
                    }
                    let new_record = DnsRecordIntf {
                        record: incoming,
                        src_intf: intf.into(),
                        size,
                        serial,
                        flushed: false,
                    };
                    record_vec.insert(0, new_record); // A new record.
                    (0, true)
                }
            };

        Some((record_vec.get(idx).unwrap(), updated))
    }

    /// Remove a record from the cache if exists, otherwise no-op
    pub(crate) fn remove(&mut self, record: &DnsRecordBox, if_index: u32) -> bool {
        let mut found = false;
        let record_name = cache_name(record.get_name());
        let record_vec = match record.get_type() {
            RRType::PTR => self.ptr.get_mut(record_name.as_ref()),
            RRType::SRV => self.srv.get_mut(record_name.as_ref()),
            RRType::TXT => self.txt.get_mut(record_name.as_ref()),
            RRType::A | RRType::AAAA => self.addr.get_mut(record_name.as_ref()),
            _ => return found,
        };
        if let Some(record_vec) = record_vec {
            record_vec.retain(|x| {
                match x.src_intf.index == if_index && x.record.matches(record.as_ref()) {
                    true => {
                        found = true;
                        false
                    }
                    false => true,
                }
            });
        }
        found
    }

    /// Ages every cached record by `elapsed`, so that time the system spent
    /// asleep counts toward the records' TTLs.
    pub(crate) fn age_records(&mut self, elapsed: Duration) {
        let all_records = self
            .ptr
            .values_mut()
            .chain(self.srv.values_mut())
            .chain(self.txt.values_mut())
            .chain(self.addr.values_mut())
            .chain(self.nsec.values_mut())
            .flatten();
        for r in all_records {
            r.record.age_by(elapsed);
        }
    }

    /// Iterates all ADDR records and remove ones that expired.
    /// Returns the expired ones in a map of names and addresses.
    pub(crate) fn evict_expired_addr(
        &mut self,
        now: Instant,
    ) -> HashMap<String, HashSet<ScopedIp>> {
        let mut removed = HashMap::new();

        self.addr.retain(|_, records| {
            records.retain(|addr| {
                let expired = addr.record.get_record().is_expired(now);
                if expired {
                    if let Some(addr_record) = addr.record.any().downcast_ref::<DnsAddress>() {
                        trace!("evict expired ADDR: {:?}", addr_record);
                        removed
                            .entry(addr.record.get_name().to_string())
                            .or_insert_with(HashSet::new)
                            .insert(addr_record.address());
                    }
                }
                !expired
            });

            !records.is_empty()
        });

        removed
    }

    /// Evicts expired PTR and SRV, TXT records for each ty_domain in the cache, and
    /// returns the set of expired instance names for each ty_domain.
    ///
    /// An instance in the returned set indicates its PTR and/or SRV record has expired.
    pub(crate) fn evict_expired_services(
        &mut self,
        now: Instant,
    ) -> HashMap<String, HashSet<String>> {
        let mut expired_instances = HashMap::new();

        // Check all ty_domain in the cache by following all PTR records, regardless
        // if the ty_domain is actively queried or not.
        for (ty_domain, ptr_records) in self.ptr.iter_mut() {
            for ptr in ptr_records.iter() {
                if let Some(dns_ptr) = ptr.record.any().downcast_ref::<DnsPointer>() {
                    let instance_name = cache_name(dns_ptr.alias());

                    // evict expired SRV records of this instance
                    if let Some(srv_records) = self.srv.get_mut(instance_name.as_ref()) {
                        srv_records.retain(|srv| {
                            let expired = srv.record.get_record().is_expired(now);
                            !expired
                        });

                        if srv_records.is_empty() {
                            debug!("expired SRV for {}: {:?}", ty_domain, instance_name);
                            expired_instances
                                .entry(ty_domain.to_string())
                                .or_insert_with(HashSet::new)
                                .insert(dns_ptr.alias().to_string());

                            // don't keep empty value for this key.
                            self.srv.remove(instance_name.as_ref());
                        }
                    }

                    // evict expired TXT records of this instance
                    if let Some(txt_records) = self.txt.get_mut(instance_name.as_ref()) {
                        txt_records.retain(|txt| !txt.record.get_record().is_expired(now))
                    }
                }
            }

            // evict expired PTR records
            ptr_records.retain(|x| {
                let expired = x.record.get_record().is_expired(now);
                if expired {
                    if let Some(dns_ptr) = x.record.any().downcast_ref::<DnsPointer>() {
                        trace!("expired PTR: domain:{ty_domain} record: {:?}", dns_ptr);
                        expired_instances
                            .entry(ty_domain.to_string())
                            .or_insert_with(HashSet::new)
                            .insert(dns_ptr.alias().to_string());
                    }
                }
                !expired
            });
        }

        expired_instances
    }

    /// Removes all records of a service type: PTR, SRV, TXT records and any ADDR records
    /// that are not referenced by any SRV record.
    pub(crate) fn remove_service_type(&mut self, ty_domain: &str) {
        let ty_domain = cache_name(ty_domain);
        let Some(ptr_records) = self.ptr.get_mut(ty_domain.as_ref()) else {
            return;
        };

        let mut hosts = HashSet::new();

        for ptr in ptr_records.iter() {
            if let Some(dns_ptr) = ptr.record.any().downcast_ref::<DnsPointer>() {
                let instance_name = cache_name(dns_ptr.alias());

                // collect all hostnames from SRV records of this instance
                if let Some(srv_records) = self.srv.get_mut(instance_name.as_ref()) {
                    for srv in srv_records.iter() {
                        if let Some(dns_srv) = srv.record.any().downcast_ref::<DnsSrv>() {
                            hosts.insert(dns_srv.host().to_ascii_lowercase());
                        }
                    }
                }

                // remove all SRV records of this instance
                self.srv.remove(instance_name.as_ref());

                // remove all TXT records of this instance
                self.txt.remove(instance_name.as_ref());
            }
        }

        self.ptr.remove(ty_domain.as_ref());

        // Check all hostnames in `hosts`: for each hostname, check if any SRV record
        // has `hostname` as its host. If no such SRV, remove the ADDR records of this hostname.
        for host in hosts {
            let mut has_srv = false;
            for srv_records in self.srv.values() {
                for srv in srv_records.iter() {
                    if let Some(dns_srv) = srv.record.any().downcast_ref::<DnsSrv>() {
                        if dns_srv.host().eq_ignore_ascii_case(&host) {
                            has_srv = true;
                            break;
                        }
                    }
                }
                if has_srv {
                    break;
                }
            }

            if !has_srv {
                self.addr.remove(&host);
            }
        }
    }

    /// Checks refresh due for PTR records of `ty_domain`.
    /// Returns all updated refresh time.
    pub(crate) fn refresh_due_ptr(&mut self, ty_domain: &str) -> HashSet<Instant> {
        let now = Instant::now();

        // Check all PTR records for this ty_domain.
        self.ptr
            .get_mut(cache_name(ty_domain).as_ref())
            .into_iter()
            .flatten()
            .filter_map(|record| record.record.updated_refresh_time(now))
            .collect()
    }

    /// Returns a tuple of:
    /// 1. the map of instance names together with RRType(s) that are due for refresh
    ///    its SRV or TXT records.
    /// 2. the set of new timers that are due for refresh.
    pub(crate) fn refresh_due_srv_txt(
        &mut self,
        ty_domain: &str,
    ) -> (HashMap<String, Vec<RRType>>, HashSet<Instant>) {
        let now = Instant::now();

        let instances: Vec<_> = self
            .ptr
            .get(cache_name(ty_domain).as_ref())
            .into_iter()
            .flatten()
            .filter(|record| !record.record.get_record().is_expired(now))
            .filter_map(|record| {
                record
                    .record
                    .any()
                    .downcast_ref::<DnsPointer>()
                    .map(|ptr| ptr.alias())
            })
            .collect();

        let mut refresh_due: HashMap<String, Vec<RRType>> = HashMap::new();
        let mut new_timers = HashSet::new();
        for instance in instances {
            // Check SRV records.
            let refresh_timers: HashSet<Instant> = self
                .srv
                .get_mut(cache_name(instance).as_ref())
                .into_iter()
                .flatten()
                .filter_map(|record| record.record.updated_refresh_time(now))
                .collect();

            if !refresh_timers.is_empty() {
                refresh_due
                    .entry(instance.to_string())
                    .and_modify(|v| v.push(RRType::SRV))
                    .or_insert(vec![RRType::SRV]);
                new_timers.extend(refresh_timers);
            }

            // Check TXT records.
            let refresh_timers: HashSet<Instant> = self
                .txt
                .get_mut(cache_name(instance).as_ref())
                .into_iter()
                .flatten()
                .filter_map(|record| record.record.updated_refresh_time(now))
                .collect();

            if !refresh_timers.is_empty() {
                refresh_due
                    .entry(instance.to_string())
                    .and_modify(|v| v.push(RRType::TXT))
                    .or_insert(vec![RRType::TXT]);
                new_timers.extend(refresh_timers);
            }
        }

        (refresh_due, new_timers)
    }

    /// Returns the set of `host`, where refreshing the A / AAAA records is due
    /// for a `ty_domain`.
    pub(crate) fn refresh_due_hosts(
        &mut self,
        ty_domain: &str,
    ) -> (HashSet<String>, HashSet<Instant>) {
        let now = Instant::now();

        let instances: Vec<_> = self
            .ptr
            .get(cache_name(ty_domain).as_ref())
            .into_iter()
            .flatten()
            .filter(|record| !record.record.get_record().is_expired(now))
            .filter_map(|record| {
                record
                    .record
                    .any()
                    .downcast_ref::<DnsPointer>()
                    .map(|ptr| ptr.alias())
            })
            .collect();

        // Collect hostnames we have browsers for by SRV records.
        let mut hostnames_browsed = HashSet::new();
        for instance in instances {
            let hosts: HashSet<String> = self
                .srv
                .get(cache_name(instance).as_ref())
                .into_iter()
                .flatten()
                .filter_map(|record| {
                    record
                        .record
                        .any()
                        .downcast_ref::<DnsSrv>()
                        .map(|srv| srv.host().to_string())
                })
                .collect();

            hostnames_browsed.extend(hosts);
        }
        let mut refresh_due = HashSet::new();
        let mut new_timers = HashSet::new();
        for hostname in hostnames_browsed {
            let refresh_timers: HashSet<Instant> = self
                .addr
                .get_mut(cache_name(&hostname).as_ref())
                .into_iter()
                .flatten()
                .filter_map(|record| record.record.updated_refresh_time(now))
                .collect();

            if !refresh_timers.is_empty() {
                refresh_due.insert(hostname);
                new_timers.extend(refresh_timers);
            }
        }
        (refresh_due, new_timers)
    }

    /// Returns the set of A/AAAA records that are due for refresh for a `hostname`.
    ///
    /// For these records, their refresh time will be updated so that they will not refresh again.
    pub(crate) fn refresh_due_hostname_resolutions(
        &mut self,
        hostname: &str,
    ) -> HashSet<(String, ScopedIp)> {
        let now = Instant::now();

        self.addr
            .get_mut(cache_name(hostname).as_ref())
            .into_iter()
            .flatten()
            .filter_map(|record| {
                let rec = record.record.get_record_mut();
                if rec.is_expired(now) || !rec.refresh_due(now) {
                    return None;
                }
                rec.refresh_no_more();

                Some((
                    hostname.to_owned(),
                    record
                        .record
                        .any()
                        .downcast_ref::<DnsAddress>()
                        .unwrap()
                        .address(),
                ))
            })
            .collect()
    }

    /// Returns a list of Known Answer for a given question of `name` with `qtype`.
    /// The timestamp `now` is passed in to check TTL.
    ///
    /// Reference:  RFC 6762 section 7.1
    pub(crate) fn get_known_answers<'a>(
        &'a self,
        name: &str,
        qtype: RRType,
        now: Instant,
        if_index: u32,
    ) -> Vec<&'a DnsRecordIntf> {
        let records_opt = match qtype {
            RRType::PTR => self.get_ptr(name),
            RRType::SRV => self.get_srv(name),
            RRType::A | RRType::AAAA => self.get_addr(name),
            RRType::TXT => self.get_txt(name),
            _ => None,
        };

        let records = match records_opt {
            Some(items) => items,
            None => return Vec::new(),
        };

        // From RFC 6762 section 7.1:
        // ..Generally, this applies only to Shared records, not Unique records,..
        //
        // ..a Multicast DNS querier SHOULD NOT include
        // records in the Known-Answer list whose remaining TTL is less than
        // half of their original TTL.
        records
            .iter()
            .filter(move |r| {
                r.src_intf.index == if_index
                    && !r.record.get_record().is_unique()
                    && !r.record.get_record().halflife_passed(now)
            })
            .collect()
    }

    /// Removes cached address records on a disabled interface, filtered by IP version.
    /// Use `IpType::V4` for A records only, `IpType::V6` for AAAA only,
    /// or `IpType::V4 | IpType::V6` for both.
    pub(crate) fn remove_addrs_on_disabled_intf(
        &mut self,
        disabled_if_index: u32,
        ip_type: IpType,
    ) {
        for (host, records) in self.addr.iter_mut() {
            records.retain(|record| {
                let Some(dns_addr) = record.record.any().downcast_ref::<DnsAddress>() else {
                    return false; // invalid address record.
                };

                // Remove the record if it is on this interface and matches the IP version filter.
                if dns_addr.interface_id.index == disabled_if_index {
                    let rr_type = dns_addr.record.entry.ty;
                    let version_matches = (rr_type == RRType::A && ip_type.contains(IpType::V4))
                        || (rr_type == RRType::AAAA && ip_type.contains(IpType::V6));
                    if version_matches {
                        debug!(
                            "removing ADDR on disabled intf: {:?} host {host}",
                            dns_addr.interface_id.name
                        );
                        return false;
                    }
                }
                true
            });
        }
    }

    /// Removes all records that were received on `intf_id`.
    /// Returns a tuple of:
    /// 1. a map of fully removed instances per ty_domain (PTR gone).
    /// 2. a set of modified instances that lost records but still have PTR entries.
    pub(crate) fn remove_records_on_intf(&mut self, intf_id: InterfaceId) -> IntfRemovalResult {
        let mut removed_instances = HashMap::new();
        let mut modified_instances = HashSet::new();

        self.ptr.iter_mut().for_each(|(name, records)| {
            let mut instances_on_intf: HashSet<String> = HashSet::new();

            // Remove PTR records on `intf_id` and collect their instance names.
            records.retain(|r| {
                if r.src_intf == intf_id {
                    if let Some(dns_ptr) = r.record.any().downcast_ref::<DnsPointer>() {
                        trace!("removing PTR on intf {:?}: {:?}", intf_id, dns_ptr);
                        instances_on_intf.insert(dns_ptr.alias().to_string());
                    }
                    false
                } else {
                    true
                }
            });

            for instance in instances_on_intf {
                // if no more record for this instance on any intf, we shall fully remove it.
                if !records.iter().any(|r| {
                    if let Some(dns_ptr) = r.record.any().downcast_ref::<DnsPointer>() {
                        dns_ptr.alias().eq_ignore_ascii_case(&instance)
                    } else {
                        false
                    }
                }) {
                    removed_instances
                        .entry(name.to_string())
                        .or_insert_with(HashSet::new)
                        .insert(instance);
                }
            }
        });

        // Remove any PTR entry that no longer has records.
        self.ptr.retain(|_, records| !records.is_empty());

        // Clean up SRV and TXT records for fully removed instances.
        let all_removed: HashSet<String> = removed_instances
            .values()
            .flatten()
            .map(|instance| cache_name(instance).into_owned())
            .collect();
        self.srv
            .retain(|instance, _| !all_removed.contains(instance));
        self.txt
            .retain(|instance, _| !all_removed.contains(instance));

        // Filter remaining SRV/TXT by intf_id
        self.srv.iter_mut().for_each(|(instance, records)| {
            let before = records.len();
            records.retain(|r| r.src_intf != intf_id);
            if records.len() != before {
                modified_instances.insert(instance.clone());
            }
        });
        self.srv.retain(|_, records| !records.is_empty());

        self.txt.iter_mut().for_each(|(instance, records)| {
            let before = records.len();
            records.retain(|r| r.src_intf != intf_id);
            if records.len() != before {
                modified_instances.insert(instance.clone());
            }
        });
        self.txt.retain(|_, records| !records.is_empty());

        // For ADDR records, track which hostnames lost records.
        let mut affected_hosts = HashSet::new();
        self.addr.iter_mut().for_each(|(host, records)| {
            let before = records.len();
            records.retain(|r| r.src_intf != intf_id);
            if records.len() != before {
                // These hosts are in lower case.
                affected_hosts.insert(host.clone());
            }
        });
        self.addr.retain(|_, records| !records.is_empty());

        // Map affected hosts back to instances via SRV hostname lookup.
        if !affected_hosts.is_empty() {
            for (instance, srv_records) in self.srv.iter() {
                for srv in srv_records {
                    if let Some(dns_srv) = srv.record.any().downcast_ref::<DnsSrv>() {
                        if affected_hosts.contains(cache_name(dns_srv.host()).as_ref())
                            && !modified_instances.contains(instance)
                        {
                            modified_instances.insert(instance.clone());
                        }
                    }
                }
            }
        }

        self.nsec.values_mut().for_each(|records| {
            records.retain(|r| r.src_intf != intf_id);
        });
        self.nsec.retain(|_, records| !records.is_empty());

        IntfRemovalResult {
            removed_instances,
            modified_instances,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MAX_PKT_DEFAULT,
        dns_parser::{CLASS_IN, DnsAddress, DnsPointer, DnsRecordExt, DnsSrv, DnsTxt, RRType},
        service_info::MyIntf,
    };
    use std::collections::HashSet;
    use std::net::IpAddr;

    fn make_intf(name: &str, index: u32) -> MyIntf {
        MyIntf {
            name: name.to_string(),
            index,
            addrs: HashSet::new(),
            max_packet_size_v4: MAX_PKT_DEFAULT,
            max_packet_size_v6: MAX_PKT_DEFAULT,
        }
    }

    /// Metadata from intf_b survives removal of address-only intf_a.
    #[test]
    fn test_modified_instance_when_intf_removed() {
        let ty_domain = "_http._tcp.local.";
        let instance = "my-svc._http._tcp.local.";
        let host = "myhost.local.";
        let addr_a: IpAddr = "192.168.1.1".parse().unwrap();
        let addr_b: IpAddr = "192.168.2.1".parse().unwrap();

        let intf_a = make_intf("en0", 1);
        let intf_b = make_intf("en1", 2);

        let mut cache = DnsCache::new();

        macro_rules! add {
            ($intf:expr, $record:expr) => {
                cache.add_or_update(&$intf, $record.boxed(), true)
            };
        }

        // PTR, SRV, TXT from intf_b only — these survive when intf_a is removed.
        add!(
            intf_b,
            DnsPointer::new(ty_domain, RRType::PTR, CLASS_IN, 4500, instance.to_string())
        );
        add!(
            intf_b,
            DnsSrv::new(instance, CLASS_IN, 4500, 0, 0, 80, host.to_string())
        );
        add!(intf_b, DnsTxt::new(instance, CLASS_IN, 4500, vec![]));

        // ADDR: each interface contributes its own address (interface is part of identity).
        let intf_a_id = InterfaceId {
            name: "en0".to_string(),
            index: 1,
        };
        let intf_b_id = InterfaceId {
            name: "en1".to_string(),
            index: 2,
        };
        add!(
            intf_a,
            DnsAddress::new(host, RRType::A, CLASS_IN, 4500, addr_a, intf_a_id.clone())
        );
        add!(
            intf_b,
            DnsAddress::new(host, RRType::A, CLASS_IN, 4500, addr_b, intf_b_id)
        );

        // Remove interface A.
        let result = cache.remove_records_on_intf(intf_a_id);

        // PTR still exists via intf_b — instance is not fully removed.
        assert!(
            result.removed_instances.is_empty(),
            "expected no removed instances, got {:?}",
            result.removed_instances
        );

        // addr_a was removed, so the instance is in modified_instances.
        assert!(
            result.modified_instances.contains(instance),
            "expected {instance} in modified_instances, got {:?}",
            result.modified_instances
        );

        // Only addr_b remains in the cache.
        let addrs = cache.get_addresses_for_host(host);
        let all_ips: HashSet<IpAddr> = addrs
            .values()
            .flatten()
            .map(|scoped| scoped.to_ip_addr())
            .collect();
        assert_eq!(all_ips, HashSet::from([addr_b]));
    }

    /// A response record that is not for us (no querier) and has no existing
    /// cache entry must be dropped *without* leaving an empty `Vec` behind in
    /// the cache map. Otherwise the cache grows by one entry per distinct name
    /// seen on the network, driven by other hosts' unsolicited traffic.
    #[test]
    fn test_not_for_us_record_leaves_no_empty_entry() {
        let ty_domain = "_other._tcp.local.";
        let instance = "someone-else._other._tcp.local.";
        let host = "otherhost.local.";
        let addr: IpAddr = "192.168.1.9".parse().unwrap();

        let intf = make_intf("en0", 1);
        let intf_id = InterfaceId {
            name: "en0".to_string(),
            index: 1,
        };

        let mut cache = DnsCache::new();

        // Feed PTR / SRV / TXT / ADDR records with `is_for_us = false` and no
        // pre-existing entries. Each must be dropped.
        macro_rules! add_not_for_us {
            ($record:expr) => {{
                let result = cache.add_or_update(&intf, $record.boxed(), false);
                assert!(
                    result.is_none(),
                    "a not-for-us record should be dropped, got {:?}",
                    result.map(|(r, _)| r.record.get_name().to_string())
                );
            }};
        }

        add_not_for_us!(DnsPointer::new(
            ty_domain,
            RRType::PTR,
            CLASS_IN,
            4500,
            instance.to_string()
        ));
        add_not_for_us!(DnsSrv::new(
            instance,
            CLASS_IN,
            4500,
            0,
            0,
            80,
            host.to_string()
        ));
        add_not_for_us!(DnsTxt::new(instance, CLASS_IN, 4500, vec![]));
        add_not_for_us!(DnsAddress::new(
            host,
            RRType::A,
            CLASS_IN,
            4500,
            addr,
            intf_id
        ));

        // None of these should have created an entry (empty or otherwise).
        assert!(
            cache.ptr.is_empty(),
            "ptr map leaked: {:?}",
            cache.ptr.keys()
        );
        assert!(
            cache.srv.is_empty(),
            "srv map leaked: {:?}",
            cache.srv.keys()
        );
        assert!(
            cache.txt.is_empty(),
            "txt map leaked: {:?}",
            cache.txt.keys()
        );
        assert!(
            cache.addr.is_empty(),
            "addr map leaked: {:?}",
            cache.addr.keys()
        );
    }

    /// Aging the cache by how long the system slept expires the records whose
    /// TTL ran out during the sleep, and keeps the rest with their remaining
    /// lifetime.
    #[test]
    fn test_age_records_expires_records_that_ran_out_during_sleep() {
        let ty_domain = "_http._tcp.local.";
        let instance = "my-svc._http._tcp.local.";
        let host = "myhost.local.";
        let intf = make_intf("en0", 1);

        let mut cache = DnsCache::new();
        cache.add_or_update(
            &intf,
            DnsPointer::new(ty_domain, RRType::PTR, CLASS_IN, 4500, instance.to_string()).boxed(),
            true,
        );
        cache.add_or_update(
            &intf,
            DnsSrv::new(instance, CLASS_IN, 30, 0, 0, 80, host.to_string()).boxed(),
            true,
        );
        assert!(cache.evict_expired_services(Instant::now()).is_empty());

        let ptr = &cache.get_ptr(ty_domain).unwrap()[0].record;
        let (ptr_expire, ptr_refresh) = (ptr.get_expire(), ptr.get_record().get_refresh_time());

        // Longer than the SRV TTL, shorter than the PTR TTL.
        let slept = Duration::from_secs(60);
        cache.age_records(slept);

        let expired = cache.evict_expired_services(Instant::now());
        assert!(
            expired[ty_domain].contains(instance),
            "the SRV record ran out during the sleep"
        );

        let ptr = &cache.get_ptr(ty_domain).unwrap()[0].record;
        assert_eq!(ptr.get_expire(), ptr_expire - slept);
        assert_eq!(ptr.get_record().get_refresh_time(), ptr_refresh - slept);
    }
}

#[cfg(test)]
mod browse_tests {
    use super::*;
    use crate::dns_parser::{
        CLASS_CACHE_FLUSH, CLASS_IN, DnsIncoming, DnsOutgoing, DnsRecordExt, FLAGS_QR_RESPONSE,
    };

    const OWNER: &str = "_responses._sub._ai-gateway._tcp.local.";
    const INSTANCE: &str = "Demo._ai-gateway._tcp.local.";
    const HOST: &str = "demo.local.";

    fn interface(index: u32) -> MyIntf {
        MyIntf {
            name: format!("lan{index}"),
            index,
            addrs: HashSet::new(),
            max_packet_size_v4: crate::MAX_PKT_DEFAULT,
            max_packet_size_v6: crate::MAX_PKT_DEFAULT,
        }
    }

    fn records(intf: &MyIntf, port: u16, auth: &str) -> Vec<DnsRecordBox> {
        let txt = ["txtvers=1", "path=/", "tls=0", auth]
            .iter()
            .flat_map(|s| std::iter::once(s.len() as u8).chain(s.bytes()))
            .collect();
        vec![
            DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 120, INSTANCE.into()).boxed(),
            DnsSrv::new(INSTANCE, CLASS_IN, 120, 0, 0, port, HOST.into()).boxed(),
            DnsTxt::new(INSTANCE, CLASS_IN, 120, txt).boxed(),
            DnsAddress::new(
                HOST,
                RRType::A,
                CLASS_IN,
                120,
                "192.0.2.10".parse().unwrap(),
                intf.into(),
            )
            .boxed(),
            DnsAddress::new(
                HOST,
                RRType::AAAA,
                CLASS_IN,
                120,
                "fe80::10".parse().unwrap(),
                intf.into(),
            )
            .boxed(),
        ]
    }

    fn ingest(cache: &mut DnsCache, intf: &MyIntf, records: Vec<DnsRecordBox>) {
        let mut message = DnsOutgoing::new(FLAGS_QR_RESPONSE);
        for record in records {
            message.add_answer_box(record);
        }
        for packet in message.to_packets(crate::MAX_PKT_DEFAULT, true) {
            let decoded = DnsIncoming::new(packet.as_bytes().to_vec(), intf.into()).unwrap();
            let records: Vec<_> = decoded.all_records().collect();
            cache.prepare_response(&records, intf.index, Instant::now());
            for record in records {
                cache.add_or_update(intf, record, true);
            }
        }
    }

    #[test]
    fn browse_capacity_preserves_services_and_recovers_after_expiry() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        for number in 1..INSTANCE_LIMIT {
            let name = format!("node{number}._ai-gateway._tcp.local.");
            ingest(
                &mut cache,
                &a,
                vec![
                    DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 120, name.clone()).boxed(),
                    DnsSrv::new(&name, CLASS_IN, 120, 0, 0, 8317, HOST.into()).boxed(),
                    DnsTxt::new(&name, CLASS_IN, 120, b"\x06auth=1".to_vec()).boxed(),
                ],
            );
        }
        let overflow = "overflow._ai-gateway._tcp.local.";
        ingest(
            &mut cache,
            &a,
            vec![
                DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 120, overflow.into()).boxed(),
                DnsSrv::new(overflow, CLASS_IN, 120, 0, 0, 9000, HOST.into()).boxed(),
                DnsTxt::new(overflow, CLASS_IN, 120, b"\x06auth=0".to_vec()).boxed(),
            ],
        );
        assert_eq!(cache.ptr_count(), INSTANCE_LIMIT);
        assert_eq!(cache.srv_count(), INSTANCE_LIMIT);
        assert_eq!(cache.txt_count(), INSTANCE_LIMIT);
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now()).len(),
            INSTANCE_LIMIT
        );
        ingest(&mut cache, &a, records(&a, 8443, "auth=0"));
        let live = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(
            live.iter()
                .find(|entry| entry.service.fullname == INSTANCE)
                .unwrap()
                .service
                .port,
            8443
        );
        cache.age_records(Duration::from_secs(121));
        ingest(&mut cache, &a, records(&a, 9000, "auth=1"));
        let recovered = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].service.port, 9000);
        assert_eq!(cache.cache_usage().0, 5);
    }

    #[test]
    fn browse_address_and_history_limits_allow_flush_replacement_and_rapid_updates() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        let addresses = (1..=62)
            .map(|number| {
                DnsAddress::new(
                    HOST,
                    RRType::A,
                    CLASS_IN,
                    120,
                    std::net::Ipv4Addr::new(198, 51, 100, number).into(),
                    (&a).into(),
                )
                .boxed()
            })
            .collect();
        ingest(&mut cache, &a, addresses);
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0]
                .service
                .addresses
                .len(),
            HOST_ADDRESS_LIMIT
        );
        ingest(
            &mut cache,
            &a,
            vec![
                DnsAddress::new(
                    HOST,
                    RRType::AAAA,
                    CLASS_IN,
                    120,
                    "2001:db8::99".parse().unwrap(),
                    (&a).into(),
                )
                .boxed(),
            ],
        );
        assert_eq!(cache.addr_count(), HOST_ADDRESS_LIMIT);
        cache.age_records(Duration::from_secs(2));
        let replacement = (1..=63)
            .map(|number| {
                DnsAddress::new(
                    HOST,
                    RRType::A,
                    CLASS_IN | CLASS_CACHE_FLUSH,
                    120,
                    std::net::Ipv4Addr::new(203, 0, 113, number).into(),
                    (&a).into(),
                )
                .boxed()
            })
            .collect();
        ingest(&mut cache, &a, replacement);
        let current = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(current[0].service.addresses.len(), HOST_ADDRESS_LIMIT);
        let after_grace = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
        assert_eq!(after_grace[0].service.addresses.len(), HOST_ADDRESS_LIMIT);
        assert!(after_grace[0].service.addresses.iter().all(|ip| {
            ip.to_ip_addr().is_ipv6() || ip.to_ip_addr().to_string().starts_with("203.0.113.")
        }));
        for port in 8400..8412 {
            ingest(&mut cache, &a, records(&a, port, &format!("auth={port}")));
            let current = cache.browse_snapshot(OWNER, Instant::now());
            assert_eq!(current[0].service.port, port);
            assert_eq!(
                current[0].service.get_property_val_str("auth"),
                Some(port.to_string().as_str())
            );
            assert_eq!(cache.srv_count(), 2);
            assert_eq!(cache.txt_count(), 2);
        }
    }

    #[test]
    fn browse_byte_budget_accepts_refresh_and_flush_replacement_then_recovers() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        let text: Vec<u8> = std::iter::once(255)
            .chain(std::iter::repeat(b'a').take(255))
            .cycle()
            .take(16 * 1024)
            .collect();
        let mut accepted = Vec::new();
        for number in 0..INSTANCE_LIMIT {
            let name = format!("large{number}._ai-gateway._tcp.local.");
            if cache
                .add_or_update(
                    &a,
                    DnsTxt::new(&name, CLASS_IN, 120, text.clone()).boxed(),
                    true,
                )
                .is_some()
            {
                accepted.push(name);
            }
        }
        assert!(!accepted.is_empty());
        assert!(accepted.len() < INSTANCE_LIMIT - 1);
        let (count, bytes) = cache.cache_usage();
        assert!(bytes <= CACHE_BYTE_LIMIT);
        assert!(
            bytes
                + record_size(&DnsTxt::new(
                    "large-next._ai-gateway._tcp.local.",
                    CLASS_IN,
                    120,
                    text.clone()
                ))
                > CACHE_BYTE_LIMIT
        );
        let name = &accepted[0];
        assert!(
            cache
                .add_or_update(
                    &a,
                    DnsTxt::new(name, CLASS_IN, 120, text.clone()).boxed(),
                    true
                )
                .is_some()
        );
        assert_eq!(cache.cache_usage(), (count, bytes));
        cache.age_records(Duration::from_secs(2));
        let mut changed = text.clone();
        changed[1] = b'b';
        let update = vec![DnsTxt::new(name, CLASS_IN | CLASS_CACHE_FLUSH, 120, changed).boxed()];
        cache.prepare_response(&update, a.index, Instant::now());
        for record in update {
            assert!(cache.add_or_update(&a, record, true).is_some());
        }
        assert!(cache.cache_usage().1 <= CACHE_BYTE_LIMIT);
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].service.port,
            8317
        );
        cache.age_records(Duration::from_secs(121));
        ingest(&mut cache, &a, records(&a, 8443, "auth=0"));
        assert_eq!(cache.cache_usage().0, 5);
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].service.port,
            8443
        );
    }

    #[test]
    fn browse_record_budget_preserves_refresh_and_recovers_at_capacity() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        // Seed admitted address pressure directly; insertion and recovery still use decoded packets.
        for number in 0..CACHE_RECORD_LIMIT - 6 {
            let host = format!("filler{number}.local.");
            let record = DnsAddress::new(
                &host,
                RRType::A,
                CLASS_IN,
                120,
                "192.0.2.20".parse().unwrap(),
                (&a).into(),
            )
            .boxed();
            cache.serial += 1;
            cache.addr.insert(
                host,
                vec![DnsRecordIntf {
                    size: record_size(record.as_ref()),
                    record,
                    src_intf: (&a).into(),
                    serial: cache.serial,
                    flushed: false,
                }],
            );
        }
        ingest(
            &mut cache,
            &a,
            vec![
                DnsAddress::new(
                    "boundary.local.",
                    RRType::A,
                    CLASS_IN,
                    120,
                    "192.0.2.30".parse().unwrap(),
                    (&a).into(),
                )
                .boxed(),
            ],
        );
        assert_eq!(cache.cache_usage().0, CACHE_RECORD_LIMIT);
        ingest(
            &mut cache,
            &a,
            vec![
                DnsAddress::new(
                    "overflow.local.",
                    RRType::A,
                    CLASS_IN,
                    120,
                    "192.0.2.40".parse().unwrap(),
                    (&a).into(),
                )
                .boxed(),
            ],
        );
        assert_eq!(cache.cache_usage().0, CACHE_RECORD_LIMIT);
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].service.port,
            8317
        );
        cache.age_records(Duration::from_secs(121));
        ingest(&mut cache, &a, records(&a, 8443, "auth=0"));
        assert_eq!(cache.cache_usage().0, 5);
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].service.port,
            8443
        );
    }

    #[test]
    fn browse_completes_independently_on_each_receiving_interface() {
        let (a, b) = (interface(7), interface(8));
        let mut cache = DnsCache::new();
        let mut link_a = records(&a, 8317, "auth=1");
        let addresses = link_a.split_off(3);
        ingest(&mut cache, &a, link_a);
        let mut link_b = records(&b, 9000, "auth=0");
        ingest(&mut cache, &b, link_b.split_off(3));
        assert_eq!(cache.browse_snapshot(OWNER, Instant::now()).len(), 0);
        let queries = cache.missing_service_queries(INSTANCE, Instant::now());
        assert!(queries.contains(&(a.index, HOST, RRType::A)));
        ingest(&mut cache, &a, addresses);
        let first = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].interface.index, 7);
        assert_eq!(first[0].service.port, 8317);
        ingest(&mut cache, &b, link_b);
        let mut complete = cache.browse_snapshot(OWNER, Instant::now());
        complete.sort_by_key(|s| s.interface.index);
        assert_eq!(complete.len(), 2);
        assert_eq!(complete[0].service.ty_domain, "_ai-gateway._tcp.local.");
        assert_eq!(complete[0].service.get_property_val_str("auth"), Some("1"));
        assert_eq!(complete[1].service.port, 9000);
        assert_eq!(complete[1].service.get_property_val_str("auth"), Some("0"));
        assert!(
            cache
                .missing_service_queries(INSTANCE, Instant::now())
                .is_empty()
        );
        for index in [7, 8] {
            let answers = cache.get_known_answers(OWNER, RRType::PTR, Instant::now(), index);
            assert_eq!(answers.len(), 1);
            assert_eq!(answers[0].src_intf.index, index);
        }
        cache.age_records(Duration::from_secs(121));
        ingest(&mut cache, &b, records(&b, 9000, "auth=0"));
        let refreshed = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(refreshed.len(), 1);
        assert_eq!(refreshed[0].interface.index, 8);
    }

    #[test]
    fn browse_snapshots_track_goodbye_grace_rescue_and_interface_removal() {
        let (a, b) = (interface(7), interface(8));
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        ingest(&mut cache, &b, records(&b, 9000, "auth=0"));
        assert_eq!(cache.browse_snapshot(OWNER, Instant::now()).len(), 2);
        ingest(
            &mut cache,
            &a,
            vec![DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 0, INSTANCE.into()).boxed()],
        );
        assert_eq!(cache.browse_snapshot(OWNER, Instant::now()).len(), 2);
        let after_grace = Instant::now() + Duration::from_secs(2);
        let current = cache.browse_snapshot(OWNER, after_grace);
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].interface.index, 8);
        ingest(
            &mut cache,
            &a,
            vec![DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 120, INSTANCE.into()).boxed()],
        );
        assert_eq!(cache.browse_snapshot(OWNER, after_grace).len(), 2);
        cache.remove_records_on_intf((&a).into());
        let current = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].interface.index, 8);
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        assert_eq!(cache.browse_snapshot(OWNER, Instant::now()).len(), 2);
    }

    #[test]
    fn browse_unique_updates_and_cache_flush_stay_on_their_link() {
        let (a, b) = (interface(7), interface(8));
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        ingest(&mut cache, &b, records(&b, 9000, "auth=0"));
        cache.age_records(Duration::from_secs(2));
        ingest(
            &mut cache,
            &a,
            vec![
                DnsSrv::new(
                    INSTANCE,
                    CLASS_IN | CLASS_CACHE_FLUSH,
                    120,
                    0,
                    0,
                    0,
                    ".".into(),
                )
                .boxed(),
            ],
        );
        let mut live = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
        live.sort_by_key(|s| s.interface.index);
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].service.port, 8317);
        assert_eq!(live[1].interface.index, 8);
        ingest(
            &mut cache,
            &a,
            vec![
                DnsSrv::new(
                    INSTANCE,
                    CLASS_IN | CLASS_CACHE_FLUSH,
                    120,
                    0,
                    0,
                    8443,
                    HOST.into(),
                )
                .boxed(),
            ],
        );
        let mut live = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
        live.sort_by_key(|s| s.interface.index);
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].service.port, 8443);
        assert_eq!(live[1].service.port, 9000);
        assert_eq!(live[1].service.get_property_val_str("auth"), Some("0"));
    }

    #[test]
    fn browse_rejected_oversized_txt_preserves_previous_valid_entry() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        let previous = cache.browse_snapshot(OWNER, Instant::now())[0]
            .raw_txt
            .clone();
        cache.age_records(Duration::from_secs(2));
        let mut strings = vec![
            "txtvers=1".to_owned(),
            "path=/".into(),
            "tls=0".into(),
            "auth=1".into(),
        ];
        strings.extend(vec![format!("x={}", "a".repeat(199)); 2]);
        let wire = strings
            .iter()
            .flat_map(|s| std::iter::once(s.len() as u8).chain(s.bytes()))
            .collect::<Vec<_>>();
        ingest(
            &mut cache,
            &a,
            vec![DnsTxt::new(INSTANCE, CLASS_IN | CLASS_CACHE_FLUSH, 120, wire.clone()).boxed()],
        );
        let current = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].raw_txt, previous);
        assert_eq!(current[0].service.get_properties().len(), 4);
        assert!(wire.len() > 400);
        let after_grace = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
        assert_eq!(after_grace.len(), 1);
        assert_eq!(after_grace[0].raw_txt, previous);
        ingest(&mut cache, &a, records(&a, 8317, "auth=0"));
        let current = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(current[0].service.get_property_val_str("auth"), Some("0"));
        assert_eq!(current[0].service.get_properties().len(), 4);
        assert!(current[0].raw_txt.len() < 400);
    }

    #[test]
    fn browse_txt_budgets_count_wire_strings_and_accept_boundaries() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        let original = cache.get_txt(INSTANCE).unwrap()[0].record.get_expire();
        for wire in [
            vec![0; 65],
            [vec![255; 256].repeat(64), vec![0]].concat(),
            vec![2, b'x'],
        ] {
            assert!(
                cache
                    .add_or_update(
                        &a,
                        DnsTxt::new(INSTANCE, CLASS_IN | CLASS_CACHE_FLUSH, 120, wire).boxed(),
                        true,
                    )
                    .is_none()
            );
            assert_eq!(cache.txt_count(), 1);
            assert_eq!(
                cache.get_txt(INSTANCE).unwrap()[0].record.get_expire(),
                original
            );
        }
        // 64 strings of 255 bytes occupy exactly the non-draft 16 KiB budget.
        let legacy = vec![255; 256].repeat(64);
        cache.age_records(Duration::from_secs(1));
        assert!(
            cache
                .add_or_update(
                    &a,
                    DnsTxt::new(INSTANCE, CLASS_IN, 120, legacy.clone()).boxed(),
                    true,
                )
                .is_some()
        );
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].raw_txt,
            legacy
        );
        let draft = [
            "TxTvErS=1".to_owned(),
            format!("x={}", "a".repeat(253)),
            format!("y={}", "b".repeat(131)),
        ]
        .iter()
        .flat_map(|s| std::iter::once(s.len() as u8).chain(s.bytes()))
        .collect::<Vec<_>>();
        assert_eq!(draft.len(), 400);
        cache.age_records(Duration::from_secs(1));
        ingest(
            &mut cache,
            &a,
            vec![DnsTxt::new(INSTANCE, CLASS_IN, 120, draft.clone()).boxed()],
        );
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].raw_txt,
            draft
        );
        let mut oversized = draft.clone();
        oversized.push(0);
        ingest(
            &mut cache,
            &a,
            vec![DnsTxt::new(INSTANCE, CLASS_IN, 120, oversized).boxed()],
        );
        assert_eq!(
            cache.browse_snapshot(OWNER, Instant::now())[0].raw_txt,
            draft
        );
    }

    #[test]
    fn browse_goodbyes_do_not_insert_flush_or_promote_old_unique_data() {
        let a = interface(7);
        for goodbye_port in [8317, 8443] {
            let mut cache = DnsCache::new();
            ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
            cache.age_records(Duration::from_secs(2));
            ingest(&mut cache, &a, records(&a, 8443, "auth=0"));
            let before = cache
                .get_srv(INSTANCE)
                .unwrap()
                .iter()
                .map(|r| (r.record.get_created(), r.record.get_expire()))
                .collect::<Vec<_>>();
            let auth = if goodbye_port == 8317 {
                "auth=1"
            } else {
                "auth=0"
            };
            let txt = records(&a, goodbye_port, auth).remove(2);
            let txt = txt.any().downcast_ref::<DnsTxt>().unwrap().text().to_vec();
            ingest(
                &mut cache,
                &a,
                vec![
                    DnsSrv::new(
                        INSTANCE,
                        CLASS_IN | CLASS_CACHE_FLUSH,
                        0,
                        0,
                        0,
                        goodbye_port,
                        HOST.into(),
                    )
                    .boxed(),
                    DnsTxt::new(INSTANCE, CLASS_IN | CLASS_CACHE_FLUSH, 0, txt).boxed(),
                ],
            );
            for (record, (created, expires)) in cache.get_srv(INSTANCE).unwrap().iter().zip(before)
            {
                assert_eq!(record.record.get_created(), created);
                assert_eq!(record.record.get_record().get_ttl(), 120);
                let srv = record.record.any().downcast_ref::<DnsSrv>().unwrap();
                if srv.port() != goodbye_port {
                    assert_eq!(record.record.get_expire(), expires);
                }
            }
            let current = cache.browse_snapshot(OWNER, Instant::now());
            assert_eq!(current[0].service.port, 8443);
            assert_eq!(current[0].service.get_property_val_str("auth"), Some("0"));
            let after = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
            assert_eq!(after.len(), 1);
            let expected = if goodbye_port == 8317 {
                (8443, "0")
            } else {
                (8317, "1")
            };
            assert_eq!(after[0].service.port, expected.0);
            assert_eq!(
                after[0].service.get_property_val_str("auth"),
                Some(expected.1)
            );
            assert!(
                cache
                    .add_or_update(
                        &a,
                        DnsSrv::new(
                            INSTANCE,
                            CLASS_IN | CLASS_CACHE_FLUSH,
                            0,
                            0,
                            0,
                            9999,
                            HOST.into()
                        )
                        .boxed(),
                        true
                    )
                    .is_none()
            );
            assert!(
                cache
                    .add_or_update(
                        &a,
                        DnsPointer::new(
                            "_other._tcp.local.",
                            RRType::PTR,
                            CLASS_IN,
                            0,
                            "Unknown._other._tcp.local.".into()
                        )
                        .boxed(),
                        true
                    )
                    .is_none()
            );
            assert_eq!(cache.srv_count(), 2);
            assert_eq!(cache.ptr_count(), 1);
            cache.age_records(Duration::from_secs(2));
            ingest(&mut cache, &a, records(&a, goodbye_port, auth));
            let rescued = cache.browse_snapshot(OWNER, Instant::now() + Duration::from_secs(2));
            assert_eq!(rescued[0].service.port, goodbye_port);
            assert_eq!(
                rescued[0].service.get_property_val_str("auth"),
                Some(if goodbye_port == 8317 { "1" } else { "0" })
            );
        }
        let mut cache = DnsCache::new();
        let record = DnsSrv::new(INSTANCE, CLASS_IN, 1, 0, 0, 8317, HOST.into()).boxed();
        cache.add_or_update(&a, record, true).unwrap();
        cache.age_records(Duration::from_millis(500));
        let expires = cache.get_srv(INSTANCE).unwrap()[0].record.get_expire();
        ingest(
            &mut cache,
            &a,
            vec![DnsSrv::new(INSTANCE, CLASS_IN, 0, 0, 0, 8317, HOST.into()).boxed()],
        );
        assert_eq!(
            cache.get_srv(INSTANCE).unwrap()[0].record.get_expire(),
            expires
        );
    }

    #[test]
    fn browse_dns_identity_and_missing_address_families_ignore_wire_name_case() {
        let a = interface(7);
        let mut cache = DnsCache::new();
        let mut mixed = records(&a, 8317, "auth=1");
        mixed[0] = DnsPointer::new(
            &OWNER.to_ascii_uppercase(),
            RRType::PTR,
            CLASS_IN,
            120,
            INSTANCE.to_ascii_uppercase(),
        )
        .boxed();
        mixed[1] = DnsSrv::new(
            &INSTANCE.to_ascii_lowercase(),
            CLASS_IN,
            120,
            0,
            0,
            8317,
            HOST.to_ascii_uppercase(),
        )
        .boxed();
        mixed[2] = DnsTxt::new(
            &INSTANCE.to_ascii_uppercase(),
            CLASS_IN,
            120,
            vec![6, b'a', b'u', b't', b'h', b'=', b'1'],
        )
        .boxed();
        let ipv6 = mixed.pop().unwrap();
        ingest(&mut cache, &a, mixed);
        let current = cache.browse_snapshot(OWNER, Instant::now());
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].service.port, 8317);
        let host_upper = HOST.to_ascii_uppercase();
        assert_eq!(
            cache.missing_service_queries(INSTANCE, Instant::now()),
            vec![(a.index, host_upper.as_str(), RRType::AAAA)]
        );
        ingest(&mut cache, &a, vec![ipv6]);
        assert!(
            cache
                .missing_service_queries(&INSTANCE.to_ascii_lowercase(), Instant::now())
                .is_empty()
        );
        cache.age_records(Duration::from_secs(2));
        ingest(&mut cache, &a, records(&a, 8317, "auth=1"));
        assert_eq!(cache.ptr_count(), 1);
        assert_eq!(cache.srv_count(), 1);
        assert_eq!(cache.txt_count(), 2); // Different TXT wire data remain distinct.
        assert_eq!(cache.addr_count(), 2);
        ingest(
            &mut cache,
            &a,
            vec![
                DnsTxt::new(
                    &INSTANCE.to_ascii_lowercase(),
                    CLASS_IN,
                    120,
                    b"\x06auth=1".to_vec(),
                )
                .boxed(),
            ],
        );
        assert_eq!(cache.txt_count(), 2);
        let goodbye = DnsAddress::new(
            &host_upper,
            RRType::A,
            CLASS_IN,
            0,
            "192.0.2.10".parse().unwrap(),
            (&a).into(),
        )
        .boxed();
        ingest(&mut cache, &a, vec![goodbye]);
        assert_eq!(
            cache.missing_service_queries(
                &INSTANCE.to_ascii_uppercase(),
                Instant::now() + Duration::from_secs(2)
            ),
            vec![(a.index, host_upper.as_str(), RRType::A)]
        );
        let ptr = DnsPointer::new(OWNER, RRType::PTR, CLASS_IN, 120, INSTANCE.into()).boxed();
        assert!(cache.remove(&ptr, a.index));
        assert!(cache.browse_snapshot(OWNER, Instant::now()).is_empty());
    }
}
