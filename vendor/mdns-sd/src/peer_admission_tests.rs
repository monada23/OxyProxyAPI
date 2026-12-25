use super::*;
use if_addrs::{Ifv4Addr, Ifv6Addr};

const INDEX: u32 = 7;
const SERVICE_TYPE: &str = "_gateway._tcp.local.";
const LOCAL_V4: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 10);

fn admission_daemon() -> Zeroconf {
    let poller = Poll::new().unwrap();
    let waker = Arc::new(Waker::new(poller.registry(), Token(WAKER_EVENT_KEY)).unwrap());
    let (sender, _) = bounded(1);
    // Packet dispatch uses synthetic interface metadata and owns no network sockets.
    let sockets = MulticastSockets {
        ipv4: Err(e_fmt!("packet-only IPv4")),
        ipv6: Err(e_fmt!("packet-only IPv6")),
    };
    let mut daemon = Zeroconf::new(waker, poller, sockets, 42424, sender);
    let addrs = [
        IfAddr::V4(Ifv4Addr {
            ip: LOCAL_V4,
            netmask: Ipv4Addr::new(255, 255, 255, 0),
            broadcast: None,
            prefixlen: 24,
        }),
        IfAddr::V6(Ifv6Addr {
            ip: "2001:db8:1::10".parse().unwrap(),
            netmask: Ipv6Addr::from(u128::MAX << 64),
            broadcast: None,
            prefixlen: 64,
        }),
        IfAddr::V6(Ifv6Addr {
            ip: "fe80::10".parse().unwrap(),
            netmask: Ipv6Addr::from(u128::MAX << 64),
            broadcast: None,
            prefixlen: 64,
        }),
    ];
    daemon.my_intfs.insert(
        INDEX,
        MyIntf {
            name: "packet-test".to_owned(),
            index: INDEX,
            addrs: addrs.iter().cloned().collect(),
            max_packet_size_v4: MAX_PKT_DEFAULT,
            max_packet_size_v6: MAX_PKT_DEFAULT,
        },
    );
    daemon.my_intfs.insert(
        8,
        MyIntf {
            name: "other-packet-test".to_owned(),
            index: 8,
            addrs: HashSet::from([IfAddr::V4(Ifv4Addr {
                ip: Ipv4Addr::new(198, 51, 100, 10),
                netmask: Ipv4Addr::new(255, 255, 255, 0),
                broadcast: None,
                prefixlen: 24,
            })]),
            max_packet_size_v4: MAX_PKT_DEFAULT,
            max_packet_size_v6: MAX_PKT_DEFAULT,
        },
    );
    daemon.dns_registry_map.insert(INDEX, DnsRegistry::new());
    daemon.accept_unsolicited = true;
    daemon
}

fn service_packet(instance: &str, flags: u16, id: u16) -> Vec<u8> {
    let fullname = format!("{instance}.{SERVICE_TYPE}");
    let hostname = format!("{instance}.local.");
    let mut out = DnsOutgoing::new(flags);
    out.set_id(id);
    out.set_multicast(id == 0);
    out.add_answer_record(DnsPointer::new(
        SERVICE_TYPE,
        RRType::PTR,
        CLASS_IN,
        120,
        fullname.clone(),
    ));
    out.add_authority(
        DnsPointer::new(
            SERVICE_TYPE,
            RRType::PTR,
            CLASS_IN,
            120,
            format!("probe.{SERVICE_TYPE}"),
        )
        .boxed(),
    );
    out.add_additional_answer(DnsSrv::new(
        &fullname,
        CLASS_IN | CLASS_CACHE_FLUSH,
        120,
        0,
        0,
        8317,
        hostname.clone(),
    ));
    out.add_additional_answer(DnsTxt::new(
        &fullname,
        CLASS_IN | CLASS_CACHE_FLUSH,
        120,
        b"\x09txtvers=1".to_vec(),
    ));
    for ip in ["192.0.2.20", "fe80::20"] {
        let ip: IpAddr = ip.parse().unwrap();
        out.add_additional_answer(DnsAddress::new(
            &hostname,
            ip_address_rr_type(&ip),
            CLASS_IN | CLASS_CACHE_FLUSH,
            120,
            ip,
            InterfaceId {
                name: "packet-test".to_owned(),
                index: INDEX,
            },
        ));
    }
    let mut packets = out.to_data_on_wire(MAX_PKT_DEFAULT, true);
    assert_eq!(packets.len(), 1);
    packets.remove(0)
}

#[test]
fn response_peer_admission_preserves_accepted_discovery_and_recovers() {
    // Expected membership follows CPA browseCache.validPeer, including off-link multicast.
    let cases = [
        (
            "IPv4 multicast",
            "192.0.2.20:5353",
            "224.0.0.251",
            INDEX as u64,
            true,
        ),
        (
            "off-subnet IPv4 multicast",
            "198.51.100.20:5353",
            "224.0.0.251",
            INDEX as u64,
            true,
        ),
        (
            "IPv4 unicast",
            "192.0.2.20:5353",
            "192.0.2.10",
            INDEX as u64,
            true,
        ),
        (
            "IPv4 link-local unicast",
            "169.254.1.20:5353",
            "192.0.2.10",
            INDEX as u64,
            true,
        ),
        (
            "IPv6 multicast",
            "[fe80::20%7]:5353",
            "ff02::fb",
            INDEX as u64,
            true,
        ),
        (
            "off-prefix IPv6 multicast",
            "[2001:db8:2::20]:5353",
            "ff02::fb",
            INDEX as u64,
            true,
        ),
        (
            "IPv6 unicast",
            "[2001:db8:1::20]:5353",
            "2001:db8:1::10",
            INDEX as u64,
            true,
        ),
        (
            "IPv6 link-local unicast",
            "[fe80::20%7]:5353",
            "2001:db8:1::10",
            INDEX as u64,
            true,
        ),
        (
            "IPv6 scoped local destination",
            "[fe80::20%7]:5353",
            "fe80::10",
            INDEX as u64,
            true,
        ),
        (
            "IPv4-mapped unicast",
            "[::ffff:192.0.2.20]:5353",
            "::ffff:192.0.2.10",
            INDEX as u64,
            true,
        ),
        (
            "ephemeral port",
            "192.0.2.20:45000",
            "224.0.0.251",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 ephemeral port",
            "[fe80::20%7]:45000",
            "ff02::fb",
            INDEX as u64,
            false,
        ),
        (
            "off-subnet IPv4 unicast",
            "198.51.100.20:5353",
            "192.0.2.10",
            INDEX as u64,
            false,
        ),
        (
            "off-prefix IPv6 unicast",
            "[2001:db8:2::20]:5353",
            "2001:db8:1::10",
            INDEX as u64,
            false,
        ),
        (
            "other local IPv4 destination",
            "192.0.2.20:5353",
            "192.0.2.11",
            INDEX as u64,
            false,
        ),
        (
            "other local IPv6 destination",
            "[fe80::20%7]:5353",
            "fe80::11",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 multicast destination",
            "192.0.2.20:5353",
            "224.0.0.252",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 multicast destination",
            "[fe80::20%7]:5353",
            "ff02::fc",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 unspecified source",
            "0.0.0.0:5353",
            "224.0.0.251",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 unspecified source",
            "[::]:5353",
            "ff02::fb",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 multicast source",
            "224.0.0.251:5353",
            "224.0.0.251",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 multicast source",
            "[ff02::fb]:5353",
            "ff02::fb",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 loopback source",
            "127.0.0.1:5353",
            "224.0.0.251",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 loopback source",
            "[::1]:5353",
            "ff02::fb",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 unspecified destination",
            "192.0.2.20:5353",
            "0.0.0.0",
            INDEX as u64,
            false,
        ),
        (
            "IPv6 unspecified destination",
            "[fe80::20%7]:5353",
            "::",
            INDEX as u64,
            false,
        ),
        (
            "IPv4 broadcast destination",
            "192.0.2.20:5353",
            "255.255.255.255",
            INDEX as u64,
            false,
        ),
        (
            "mixed source family",
            "[fe80::20%7]:5353",
            "224.0.0.251",
            INDEX as u64,
            false,
        ),
        (
            "mixed destination family",
            "192.0.2.20:5353",
            "ff02::fb",
            INDEX as u64,
            false,
        ),
        (
            "other selected interface",
            "192.0.2.20:5353",
            "192.0.2.10",
            8,
            false,
        ),
        (
            "disabled interface family",
            "[fe80::20%8]:5353",
            "ff02::fb",
            8,
            false,
        ),
        (
            "unknown interface",
            "192.0.2.20:5353",
            "224.0.0.251",
            99,
            false,
        ),
        (
            "missing interface",
            "192.0.2.20:5353",
            "224.0.0.251",
            0,
            false,
        ),
        (
            "oversized interface",
            "192.0.2.20:5353",
            "224.0.0.251",
            (1u64 << 32) + INDEX as u64,
            false,
        ),
    ];
    for (label, src, dst, index, admitted) in cases {
        let mut daemon = admission_daemon();
        let pktinfo = PktInfo {
            addr_src: src.parse().unwrap(),
            addr_dst: dst.parse().unwrap(),
            if_index: index,
        };
        daemon.handle_packet(
            service_packet("candidate", FLAGS_QR_RESPONSE | FLAGS_AA, 0),
            pktinfo.clone(),
            pktinfo.addr_dst.is_ipv4(),
        );
        daemon.handle_packet(
            service_packet("gateway", FLAGS_QR_RESPONSE | FLAGS_AA, 0),
            PktInfo {
                addr_src: "192.0.2.20:5353".parse().unwrap(),
                addr_dst: GROUP_ADDR_V4.into(),
                if_index: INDEX.into(),
            },
            true,
        );
        let expected = if admitted { 2 } else { 1 };
        assert_eq!(daemon.cache.ptr_count(), expected, "{label}");
        assert_eq!(daemon.cache.srv_count(), expected, "{label}");
        assert_eq!(daemon.cache.txt_count(), expected, "{label}");
        assert_eq!(daemon.cache.addr_count(), expected * 2, "{label}");
        let snapshot = daemon.cache.browse_snapshot(SERVICE_TYPE, Instant::now());
        assert_eq!(snapshot.len(), expected, "{label}");
        assert!(
            snapshot
                .iter()
                .any(|entry| entry.service.fullname == format!("gateway.{SERVICE_TYPE}")),
            "{}",
            label
        );
        for entry in snapshot {
            assert_eq!(entry.interface.index, INDEX, "{label}");
            assert_eq!(entry.service.port, 8317, "{label}");
            for address in entry.service.addresses {
                match address {
                    ScopedIp::V4(ip) => {
                        assert_eq!(ip.interface_ids(), &[entry.interface.clone()], "{label}")
                    }
                    ScopedIp::V6(ip) => assert_eq!(ip.scope_id(), &entry.interface, "{label}"),
                }
            }
        }
    }
}

#[test]
fn response_peer_admission_preserves_cache_until_successful_response() {
    let mut daemon = admission_daemon();
    let peer = PktInfo {
        addr_src: "192.0.2.20:5353".parse().unwrap(),
        addr_dst: GROUP_ADDR_V4.into(),
        if_index: INDEX.into(),
    };
    for (instance, flags, id) in [
        ("query", FLAGS_QR_QUERY, 0),
        ("opcode", FLAGS_QR_RESPONSE | 0x0800, 0),
        ("rcode", FLAGS_QR_RESPONSE | 3, 0),
        ("id", FLAGS_QR_RESPONSE, 9),
        ("gateway", FLAGS_QR_RESPONSE | FLAGS_AA, 0),
    ] {
        daemon.handle_packet(service_packet(instance, flags, id), peer.clone(), true);
    }
    let snapshot = daemon.cache.browse_snapshot(SERVICE_TYPE, Instant::now());
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].service.port, 8317);
    assert_eq!(
        snapshot[0].service.fullname,
        format!("gateway.{SERVICE_TYPE}")
    );
    assert_eq!(daemon.cache.ptr_count(), 1);
    assert_eq!(daemon.cache.srv_count(), 1);
    assert_eq!(daemon.cache.txt_count(), 1);
    assert_eq!(daemon.cache.addr_count(), 2);
}

#[test]
fn response_peer_admission_keeps_probe_ownership_until_valid_conflict() {
    let mut daemon = admission_daemon();
    let intf = &daemon.my_intfs[&INDEX];
    let mut probe = Probe::new(Instant::now());
    probe.insert_record(
        DnsAddress::new(
            "candidate.local.",
            RRType::A,
            CLASS_IN,
            120,
            LOCAL_V4.into(),
            intf.into(),
        )
        .boxed(),
    );
    daemon
        .dns_registry_map
        .get_mut(&INDEX)
        .unwrap()
        .probing
        .insert("candidate.local.".to_owned(), probe);
    let mut packet = DnsOutgoing::new(FLAGS_QR_RESPONSE | FLAGS_AA);
    packet.add_answer_record(DnsAddress::new(
        "candidate.local.",
        RRType::A,
        CLASS_IN,
        120,
        "192.0.2.20".parse().unwrap(),
        intf.into(),
    ));
    let wire = packet.to_data_on_wire(MAX_PKT_DEFAULT, true).remove(0);
    daemon.handle_packet(
        wire.clone(),
        PktInfo {
            addr_src: "192.0.2.20:45000".parse().unwrap(),
            addr_dst: GROUP_ADDR_V4.into(),
            if_index: INDEX.into(),
        },
        true,
    );
    assert_eq!(
        daemon.dns_registry_map[&INDEX].resolve_name("candidate.local."),
        "candidate.local."
    );
    daemon.handle_packet(
        wire,
        PktInfo {
            addr_src: "192.0.2.20:5353".parse().unwrap(),
            addr_dst: GROUP_ADDR_V4.into(),
            if_index: INDEX.into(),
        },
        true,
    );
    assert_eq!(
        daemon.dns_registry_map[&INDEX].resolve_name("candidate.local."),
        "candidate-2.local."
    );
    assert_eq!(daemon.cache.addr_count(), 1);
}

#[test]
fn response_peer_admission_preserves_custom_port_queries() {
    let mut daemon = admission_daemon();
    let mut service = ServiceInfo::new(
        SERVICE_TYPE,
        "local",
        "local.local.",
        IpAddr::V4(LOCAL_V4),
        8317,
        None,
    )
    .unwrap();
    service.set_status(INDEX, ServiceStatus::Announced);
    daemon
        .my_services
        .insert(service.get_fullname().to_lowercase(), service);
    let mut query = DnsOutgoing::new(FLAGS_QR_QUERY);
    query.add_question(SERVICE_TYPE, RRType::PTR);
    daemon.handle_packet(
        query.to_data_on_wire(MAX_PKT_DEFAULT, true).remove(0),
        PktInfo {
            addr_src: (IpAddr::V4(LOCAL_V4), daemon.port).into(),
            addr_dst: GROUP_ADDR_V4.into(),
            if_index: INDEX.into(),
        },
        true,
    );
    assert_eq!(daemon.delayed_responses.len(), 1);
    assert_eq!(daemon.delayed_responses[0].out.answers_count(), 1);
    assert_eq!(daemon.delayed_responses[0].if_index, INDEX);
}

fn dispatch_records(daemon: &mut Zeroconf, index: u32, records: Vec<DnsRecordBox>) {
    let mut out = DnsOutgoing::new(FLAGS_QR_RESPONSE | FLAGS_AA);
    for record in records {
        out.add_answer_box(record);
    }
    for packet in out.to_data_on_wire(MAX_PKT_DEFAULT, true) {
        daemon.handle_packet(
            packet,
            PktInfo {
                addr_src: "192.0.2.20:5353".parse().unwrap(),
                addr_dst: GROUP_ADDR_V4.into(),
                if_index: index.into(),
            },
            true,
        );
    }
}

#[test]
fn browse_record_admission_preserves_valid_state_and_accepts_recovery() {
    let mut daemon = admission_daemon();
    let (sender, _events) = bounded(64);
    daemon
        .service_queriers
        .insert(SERVICE_TYPE.to_owned(), sender);
    let peer = PktInfo {
        addr_src: "192.0.2.20:5353".parse().unwrap(),
        addr_dst: GROUP_ADDR_V4.into(),
        if_index: INDEX.into(),
    };
    daemon.handle_packet(
        service_packet("gateway", FLAGS_QR_RESPONSE | FLAGS_AA, 0),
        peer,
        true,
    );
    daemon.cache.age_records(Duration::from_secs(2));
    let name = format!("gateway.{SERVICE_TYPE}");
    let foreign = "Other._unrelated._tcp.local.";
    dispatch_records(
        &mut daemon,
        INDEX,
        vec![
            DnsPointer::new(SERVICE_TYPE, RRType::PTR, CLASS_IN, 120, foreign.into()).boxed(),
            DnsSrv::new(foreign, CLASS_IN, 120, 0, 0, 9999, "foreign.local.".into()).boxed(),
            DnsTxt::new(foreign, CLASS_IN, 120, b"\x09txtvers=1".to_vec()).boxed(),
            DnsSrv::new(
                &name,
                3 | CLASS_CACHE_FLUSH,
                120,
                0,
                0,
                9999,
                "gateway.local.".into(),
            )
            .boxed(),
            DnsTxt::new(&name, 3 | CLASS_CACHE_FLUSH, 120, b"\x09txtvers=2".to_vec()).boxed(),
            DnsSrv::new(
                &name,
                CLASS_IN | CLASS_CACHE_FLUSH,
                120,
                0,
                0,
                9999,
                "bad_host.local.".into(),
            )
            .boxed(),
            DnsAddress::new(
                "bad_host.local.",
                RRType::A,
                CLASS_IN,
                120,
                "192.0.2.99".parse().unwrap(),
                InterfaceId::default(),
            )
            .boxed(),
        ],
    );
    let preserved = daemon
        .cache
        .browse_snapshot(SERVICE_TYPE, Instant::now() + Duration::from_secs(2));
    assert_eq!(preserved.len(), 1);
    assert_eq!(preserved[0].service.port, 8317);
    assert_eq!(preserved[0].raw_txt, b"\x09txtvers=1");
    assert_eq!(daemon.cache.ptr_count(), 1);
    assert_eq!(daemon.cache.srv_count(), 1);
    assert_eq!(daemon.cache.txt_count(), 1);
    assert_eq!(daemon.cache.addr_count(), 2);
    let escaped = format!(r"Room\.A.{SERVICE_TYPE}");
    dispatch_records(
        &mut daemon,
        INDEX,
        vec![
            DnsSrv::new(
                &name,
                CLASS_IN | CLASS_CACHE_FLUSH,
                120,
                0,
                0,
                8443,
                "external.example.".into(),
            )
            .boxed(),
            DnsTxt::new(
                &name,
                CLASS_IN | CLASS_CACHE_FLUSH,
                120,
                b"\x09txtvers=2".to_vec(),
            )
            .boxed(),
            DnsPointer::new(SERVICE_TYPE, RRType::PTR, CLASS_IN, 120, escaped.clone()).boxed(),
            DnsSrv::new(
                &escaped,
                CLASS_IN,
                120,
                0,
                0,
                9000,
                "external.example.".into(),
            )
            .boxed(),
            DnsTxt::new(&escaped, CLASS_IN, 120, b"\x09txtvers=1".to_vec()).boxed(),
            DnsAddress::new(
                "external.example.",
                RRType::A,
                CLASS_IN,
                120,
                "192.0.2.30".parse().unwrap(),
                InterfaceId::default(),
            )
            .boxed(),
        ],
    );
    let recovered = daemon
        .cache
        .browse_snapshot(SERVICE_TYPE, Instant::now() + Duration::from_secs(2));
    assert_eq!(recovered.len(), 2);
    let gateway = recovered
        .iter()
        .find(|entry| entry.service.fullname == name)
        .unwrap();
    assert_eq!(gateway.service.port, 8443);
    assert_eq!(gateway.service.host, "external.example.");
    assert_eq!(gateway.raw_txt, b"\x09txtvers=2");
    assert!(recovered
        .iter()
        .any(|entry| entry.service.fullname == escaped));
}

#[test]
fn dependency_query_packets_follow_the_receiving_link_and_stop_after_recovery() {
    let mut daemon = admission_daemon();
    for index in [INDEX, 8] {
        daemon.handle_packet(
            service_packet("gateway", FLAGS_QR_RESPONSE | FLAGS_AA, 0),
            PktInfo {
                addr_src: "192.0.2.20:5353".parse().unwrap(),
                addr_dst: GROUP_ADDR_V4.into(),
                if_index: index.into(),
            },
            true,
        );
    }
    dispatch_records(
        &mut daemon,
        INDEX,
        vec![DnsAddress::new(
            "gateway.local.",
            RRType::AAAA,
            CLASS_IN,
            0,
            "fe80::20".parse().unwrap(),
            InterfaceId::default(),
        )
        .boxed()],
    );
    daemon.cache.age_records(Duration::from_secs(2));
    let name = format!("gateway.{SERVICE_TYPE}");
    let pending = daemon.cache.missing_service_queries(&name, Instant::now());
    assert_eq!(pending, vec![(INDEX, "gateway.local.", RRType::AAAA)]);
    for (index, host, kind) in pending {
        let questions = [(host, kind)];
        let packets: Vec<_> = daemon.query_packets(&questions, Some(index)).collect();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].0.index, INDEX);
        let wire = packets[0]
            .1
            .to_data_on_wire(MAX_PKT_DEFAULT, true)
            .remove(0);
        let query = DnsIncoming::new(wire, packets[0].0.into()).unwrap();
        assert!(query.is_query());
        assert_eq!(query.questions().len(), 1);
        assert_eq!(query.questions()[0].entry_name(), "gateway.local.");
        assert_eq!(query.questions()[0].entry_type(), RRType::AAAA);
    }
    assert!(daemon.query_unresolved(&name));
    dispatch_records(
        &mut daemon,
        INDEX,
        vec![DnsAddress::new(
            "gateway.local.",
            RRType::AAAA,
            CLASS_IN,
            120,
            "fe80::20".parse().unwrap(),
            InterfaceId::default(),
        )
        .boxed()],
    );
    assert!(!daemon.query_unresolved(&name));
    let snapshot = daemon.cache.browse_snapshot(SERVICE_TYPE, Instant::now());
    assert_eq!(snapshot.len(), 2);
    assert!(snapshot
        .iter()
        .all(|entry| entry.service.addresses.len() == 2));
}
