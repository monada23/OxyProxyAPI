use btls::{
    asn1::Asn1Time,
    bn::BigNum,
    hash::MessageDigest,
    pkey::PKey,
    rsa::Rsa,
    ssl::{Ssl, SslAcceptor, SslMethod},
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, SubjectAlternativeName},
    },
};
use oxyproxy_api::{
    runtime::plugin_store::{PluginStore, current_platform},
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{Cursor, Write},
    path::PathBuf,
    process::Command,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

type Reply = (u16, String, Vec<u8>);

async fn headers(stream: &mut (impl AsyncRead + Unpin)) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        assert!(bytes.len() < 16384);
        bytes.push(stream.read_u8().await.unwrap());
    }
    String::from_utf8(bytes).unwrap()
}

fn release(repository: &str, assets: bool) -> Vec<u8> {
    let (os, arch, _) = current_platform();
    serde_json::to_vec(&json!({"tag_name":"v1.2.0","assets":if assets {
        json!([
            {"name":format!("fixture_1.2.0_{os}_{arch}.zip"),"url":format!("https://api.github.com/{repository}/archive"),"browser_download_url":"https://unreachable.invalid/archive"},
            {"name":"checksums.txt","url":format!("https://api.github.com/{repository}/checksums"),"browser_download_url":"https://unreachable.invalid/checksums"}
        ])
    } else {json!([])}})).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_release_install_parity() {
    // Isolate certificate roots and auth environment before the transport initializes native roots.
    let root = if let Some(root) = std::env::var_os("OXY_RELEASE_PARITY_ROOT") {
        PathBuf::from(root)
    } else {
        let root = tempfile::tempdir().unwrap();
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "api.github.com").unwrap();
        let name = name.build();
        let mut cert = X509::builder().unwrap();
        cert.set_version(2).unwrap();
        cert.set_serial_number(&BigNum::from_u32(97).unwrap().to_asn1_integer().unwrap())
            .unwrap();
        cert.set_subject_name(&name).unwrap();
        cert.set_issuer_name(&name).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
            .unwrap();
        cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
            .unwrap();
        cert.append_extension(&BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        cert.append_extension(
            &SubjectAlternativeName::new()
                .dns("api.github.com")
                .build(&cert.x509v3_context(None, None))
                .unwrap(),
        )
        .unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        std::fs::write(root.path().join("ca.pem"), cert.build().to_pem().unwrap()).unwrap();
        std::fs::write(
            root.path().join("key.pem"),
            key.private_key_to_pem_pkcs8().unwrap(),
        )
        .unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "standalone_release_install_parity",
                "--nocapture",
            ])
            .env("OXY_RELEASE_PARITY_ROOT", root.path())
            .env("SSL_CERT_FILE", root.path().join("ca.pem"))
            .env_remove("SSL_CERT_DIR")
            .env_remove("GITHUB_TOKEN")
            .env_remove("github_token")
            .env_remove("GITSTORE_GIT_TOKEN")
            .env("OXY_RELEASE_METADATA_AUTH", "metadata-secret")
            .env("OXY_RELEASE_ARTIFACT_AUTH", "artifact-secret")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), async move {
        let (os, arch, ext) = current_platform();
        let native = root.join(format!("fixture.{ext}"));
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") { &["-dynamiclib", "-fPIC"][..] } else { &["-shared", "-fPIC"][..] })
            .arg(format!("-DLOG_PATH={:?}", root.join("native.log").to_str().unwrap()))
            .arg("tests/fixtures/compat/legacy_plugin_operations/native.c")
            .arg("-o").arg(&native).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let native = std::fs::read(native).unwrap();
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        zip.start_file(format!("fixture.{ext}"), zip::write::SimpleFileOptions::default().unix_permissions(0o751)).unwrap();
        zip.write_all(&native).unwrap();
        let archive = zip.finish().unwrap().into_inner();
        let archive_name = format!("fixture_1.2.0_{os}_{arch}.zip");
        let checksums = format!("# release artifacts\n{}  other.zip\n{:X}  *{archive_name}\n", "0".repeat(64), Sha256::digest(&archive)).into_bytes();
        let mut replies = BTreeMap::<String, Reply>::new();
        for repository in ["latest", "alternate", "checksum", "zip", "mismatch"] {
            replies.insert(format!("/repos/acme/{repository}/releases/latest"), (200, String::new(), release(repository, true)));
            replies.insert(format!("/repos/acme/{repository}/releases/tags/v1.2.0"), (200, String::new(), release(repository, true)));
            replies.insert(format!("/{repository}/archive"), (200, String::new(), archive.clone()));
            replies.insert(format!("/{repository}/checksums"), (200, String::new(), checksums.clone()));
        }
        // Latest-only credentials must not be required at the tag endpoint.
        replies.remove("/repos/acme/latest/releases/tags/v1.2.0");
        replies.insert("/repos/acme/alternate/releases/tags/1.2.0".into(), (200, String::new(), release("alternate", false)));
        replies.insert("/repos/acme/checksum/releases/tags/1.2.0".into(), (200, String::new(), release("bad-checksum", true)));
        replies.insert("/repos/acme/reverse/releases/tags/V1.2.0".into(), (200, String::new(), release("reverse", false)));
        let mut reverse: Value = serde_json::from_slice(&release("reverse", true)).unwrap();
        reverse["tag_name"] = json!("1.2.0");
        replies.insert("/repos/acme/reverse/releases/tags/1.2.0".into(), (200, String::new(), serde_json::to_vec(&reverse).unwrap()));
        replies.insert("/reverse/archive".into(), (200, String::new(), archive.clone()));
        replies.insert("/reverse/checksums".into(), (200, String::new(), checksums.clone()));
        replies.insert("/bad-checksum/archive".into(), (200, String::new(), archive.clone()));
        replies.insert("/bad-checksum/checksums".into(), (200, String::new(), format!("{}  {archive_name}\n", "0".repeat(64)).into_bytes()));
        replies.insert("/repos/acme/zip/releases/tags/1.2.0".into(), (200, String::new(), release("bad-zip", true)));
        let invalid_zip = b"not a zip".to_vec();
        replies.insert("/bad-zip/archive".into(), (200, String::new(), invalid_zip.clone()));
        replies.insert("/bad-zip/checksums".into(), (200, String::new(), format!("{:x}  {archive_name}\n", Sha256::digest(&invalid_zip)).into_bytes()));
        let mut mismatch: Value = serde_json::from_slice(&release("mismatch", true)).unwrap();
        mismatch["tag_name"] = json!("v9.0.0");
        replies.insert("/repos/acme/mismatch/releases/tags/1.2.0".into(), (200, String::new(), serde_json::to_vec(&mismatch).unwrap()));
        let retry_at = chrono::Utc::now().timestamp() + 3600;
        replies.insert("/repos/acme/limited/releases/tags/1.2.0".into(), (429, format!("X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: {retry_at}\r\n"), b"{}".to_vec()));
        let mut gates = BTreeMap::new();
        for repository in ["coalesced", "handoff", "dropped", "follower", "slot-a", "slot-b", "slot-queued", "cooldown-a", "cooldown-b", "cooldown-queued"] {
            let path = format!("/repos/acme/{repository}/releases/latest");
            gates.insert(path.clone(), Arc::new(tokio::sync::Semaphore::new(0)));
            replies.insert(path, if repository.starts_with("cooldown-") {
                (429, format!("X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: {retry_at}\r\n"), b"{}".to_vec())
            } else {
                (200, String::new(), release(repository, false))
            });
        }
        let gates = Arc::new(gates);
        let server_gates = gates.clone();
        let (started, mut requests) = tokio::sync::mpsc::unbounded_channel();
        replies.insert("/repos/acme/cancelled/releases/tags/1.2.0".into(), (200, String::new(), release("cancelled", false)));
        replies.insert("/direct/archive".into(), (200, String::new(), archive.clone()));
        let cert = X509::from_pem(&std::fs::read(root.join("ca.pem")).unwrap()).unwrap();
        let key = PKey::private_key_from_pem(&std::fs::read(root.join("key.pem")).unwrap()).unwrap();
        let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
        acceptor.set_certificate(&cert).unwrap();
        acceptor.set_private_key(&key).unwrap();
        let acceptor = Arc::new(acceptor.build());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let observed = calls.clone();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let cancel = CancellationToken::new();
        let cancelled = cancel.clone();
        let replies = Arc::new(replies);
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut socket, _) = tokio::select! { _ = stopped.cancelled() => break, accepted = listener.accept() => accepted.unwrap() };
                let acceptor = acceptor.clone();
                let calls = observed.clone();
                let replies = replies.clone();
                let cancelled = cancelled.clone();
                let gates = server_gates.clone();
                let started = started.clone();
                connections.spawn(async move {
                    assert!(headers(&mut socket).await.starts_with("CONNECT api.github.com:443 "));
                    socket.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await.unwrap();
                    let mut tls = tokio_btls::SslStream::new(Ssl::new(acceptor.context()).unwrap(), socket).unwrap();
                    std::pin::Pin::new(&mut tls).accept().await.unwrap();
                    let request = headers(&mut tls).await;
                    let path = request.split_whitespace().nth(1).unwrap();
                    calls.lock().unwrap().push(path.to_owned());
                    if let Some(gate) = gates.get(path) {
                        started.send(path.to_owned()).unwrap();
                        gate.acquire().await.unwrap().forget();
                    }
                    let lower = request.to_ascii_lowercase();
                    if path == "/repos/acme/latest/releases/latest" {
                        assert!(lower.contains("x-metadata: metadata-secret\r\n"));
                        assert!(!lower.contains("x-artifact:"));
                    } else if !path.starts_with("/repos/") {
                        assert!(lower.contains("x-artifact: artifact-secret\r\n"));
                        assert!(!lower.contains("x-metadata:"));
                    } else {
                        assert!(!lower.contains("x-metadata:"));
                    }
                    if path.contains("/cancelled/") {
                        cancelled.cancel();
                    }
                    let fallback = (401, String::new(), Vec::new());
                    let (status, extra, body) = replies.get(path).unwrap_or(&fallback);
                    if tls.write_all(format!("HTTP/1.1 {status} Reply\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n", body.len()).as_bytes()).await.is_ok() {
                        let _ = tls.write_all(body).await;
                        let _ = tls.shutdown().await;
                    }
                });
            }
            while let Some(result) = connections.join_next().await { result.unwrap(); }
        });
        let mut config = json!({"proxy-url":proxy,"plugins":{"dir":root.join("plugins"),"store-auth":[
            {"match":"https://api.github.com/repos/acme/latest/releases/latest","type":"header","header-name":"x-metadata","header-value-env":"OXY_RELEASE_METADATA_AUTH","apply-to":["metadata"]},
            {"match":"https://api.github.com","type":"header","header-name":"x-artifact","header-value-env":"OXY_RELEASE_ARTIFACT_AUTH","apply-to":["artifact"]}
        ]}});
        let transport = Transport::new(Default::default()).unwrap();
        let store = PluginStore::default();
        let source = json!({"id":"fixture-source","url":"https://catalog.invalid/registry.json","name":"Fixture"});
        let mut plugin = json!({"id":"fixture","version":"1.0.0","repository":"https://github.com/acme/latest","install":{"type":"github-release","unknown":"discarded","artifacts":[{"url":"https://unused.invalid"}]}});
        for (installed, latest, available) in [
            ("2.0-beta", "1.9", false),
            ("1.0-beta", "2.0", true),
            ("1.2.0", "1.2", false),
            ("v1.2", "V1.3", true),
        ] {
            assert_eq!(oxyproxy_api::runtime::plugin_store::update_available(installed, latest), available);
        }
        assert!(oxyproxy_api::runtime::plugin_store::auth_configured(&config, &source, &plugin));
        let fallback_config = json!({"github-token":"fixture-fallback-token"});
        assert!(!oxyproxy_api::runtime::plugin_store::auth_configured(&fallback_config, &source, &plugin));
        let active = CancellationToken::new();
        for repository in ["coalesced", "handoff", "follower"] {
            let candidate = json!({"repository":format!("https://github.com/acme/{repository}")});
            let path = format!("/repos/acme/{repository}/releases/latest");
            let leader_cancel = CancellationToken::new();
            let follower_cancel = CancellationToken::new();
            let (leader, follower) = tokio::join!(
                store.latest(&config, &candidate, &transport, false, true, &leader_cancel),
                async {
                    assert_eq!(requests.recv().await.unwrap(), path);
                    let follower = store.latest(&config, &candidate, &transport, false, true, &follower_cancel);
                    tokio::pin!(follower);
                    assert!(futures_util::poll!(&mut follower).is_pending());
                    match repository {
                        "handoff" => {
                            leader_cancel.cancel();
                            gates[&path].add_permits(2);
                            assert_eq!(follower.await, "1.2.0");
                            assert_eq!(requests.recv().await.unwrap(), path);
                            "1.2.0".to_owned()
                        }
                        "follower" => {
                            follower_cancel.cancel();
                            let version = follower.await;
                            gates[&path].add_permits(1);
                            version
                        }
                        _ => {
                            gates[&path].add_permits(1);
                            follower.await
                        }
                    }
                }
            );
            assert_eq!(leader, if repository == "handoff" { "" } else { "1.2.0" });
            assert_eq!(follower, if repository == "follower" { "" } else { "1.2.0" });
            assert_eq!(store.latest(&config, &candidate, &transport, true, true, &active).await, "1.2.0");
            assert_eq!(store.latest(&config, &candidate, &transport, false, false, &active).await, "1.2.0");
        }
        let candidate = json!({"repository":"https://github.com/acme/dropped"});
        let path = "/repos/acme/dropped/releases/latest";
        let mut leader = Box::pin(store.latest(&config, &candidate, &transport, false, true, &active));
        tokio::select! {
            version = &mut leader => panic!("leader finished before release: {version}"),
            request = requests.recv() => assert_eq!(request.unwrap(), path),
        }
        let mut follower = Box::pin(store.latest(&config, &candidate, &transport, false, true, &active));
        assert!(futures_util::poll!(&mut follower).is_pending());
        drop(leader);
        gates[path].add_permits(2);
        assert_eq!(follower.await, "1.2.0");
        assert_eq!(requests.recv().await.unwrap(), path);

        let candidates = ["slot-a", "slot-b", "slot-queued"].map(|repository| json!({"repository":format!("https://github.com/acme/{repository}")}));
        let queued_cancel = CancellationToken::new();
        let (first, second, recovered) = tokio::join!(
            store.latest(&config, &candidates[0], &transport, false, true, &active),
            store.latest(&config, &candidates[1], &transport, false, true, &active),
            async {
                let mut started = vec![requests.recv().await.unwrap(), requests.recv().await.unwrap()];
                started.sort();
                assert_eq!(started, ["/repos/acme/slot-a/releases/latest", "/repos/acme/slot-b/releases/latest"]);
                let queued = store.latest(&config, &candidates[2], &transport, false, true, &queued_cancel);
                tokio::pin!(queued);
                assert!(futures_util::poll!(&mut queued).is_pending());
                queued_cancel.cancel();
                assert_eq!(queued.await, "");
                for repository in ["slot-a", "slot-b", "slot-queued"] {
                    gates[&format!("/repos/acme/{repository}/releases/latest")].add_permits(1);
                }
                let version = store.latest(&config, &candidates[2], &transport, false, true, &active).await;
                assert_eq!(requests.recv().await.unwrap(), "/repos/acme/slot-queued/releases/latest");
                version
            }
        );
        assert_eq!((first.as_str(), second.as_str(), recovered.as_str()), ("1.2.0", "1.2.0", "1.2.0"));

        // The shared GitHub cooldown also covers lookups queued behind the two active slots.
        let mut limited_config = config.clone();
        limited_config["github-token"] = json!("synthetic-listing-cooldown");
        let candidates = ["cooldown-a", "cooldown-b", "cooldown-queued"].map(|repository| json!({"repository":format!("https://github.com/acme/{repository}")}));
        let (first, second, queued) = tokio::join!(
            store.latest(&limited_config, &candidates[0], &transport, false, true, &active),
            store.latest(&limited_config, &candidates[1], &transport, false, true, &active),
            async {
                let mut started = vec![requests.recv().await.unwrap(), requests.recv().await.unwrap()];
                started.sort();
                assert_eq!(started, ["/repos/acme/cooldown-a/releases/latest", "/repos/acme/cooldown-b/releases/latest"]);
                let queued = store.latest(&limited_config, &candidates[2], &transport, false, true, &active);
                tokio::pin!(queued);
                assert!(futures_util::poll!(&mut queued).is_pending());
                for repository in ["cooldown-a", "cooldown-b", "cooldown-queued"] {
                    gates[&format!("/repos/acme/{repository}/releases/latest")].add_permits(1);
                }
                queued.await
            }
        );
        assert_eq!((first.as_str(), second.as_str(), queued.as_str()), ("", "", ""));
        for candidate in &candidates {
            assert_eq!(store.latest(&limited_config, candidate, &transport, true, true, &active).await, "");
        }
        for requested in ["", "v", " V "] {
            let (manifest, path) = store.install(&config, &source, &plugin, requested, &transport, || async { false }, &active).await.unwrap();
            assert_eq!(manifest["version"], "1.2.0");
            assert_eq!(manifest["release_tag"], "v1.2.0");
            assert_eq!(manifest["install"], json!({"type":"github-release"}));
            assert_eq!(manifest["repository"], "https://github.com/acme/latest");
            assert_eq!(std::fs::read(path).unwrap(), native);
        }
        for repository in ["alternate", "checksum", "zip", "mismatch"] {
            plugin["repository"] = json!(format!("https://github.com/acme/{repository}"));
            let (manifest, path) = store.install(&config, &source, &plugin, " 1.2.0 ", &transport, || async { false }, &active).await.unwrap();
            assert_eq!(manifest["version"], "1.2.0");
            assert_eq!(manifest["release_tag"], "v1.2.0");
            assert_eq!(std::fs::read(path).unwrap(), native);
        }
        plugin["repository"] = json!("https://github.com/acme/reverse");
        let (manifest, path) = store.install(&config, &source, &plugin, " V1.2.0 ", &transport, || async { false }, &active).await.unwrap();
        assert_eq!(manifest["release_tag"], "1.2.0");
        assert_eq!(std::fs::read(path).unwrap(), native);
        plugin["repository"] = json!("https://github.com/acme/cancelled");
        assert!(store.install(&config, &source, &plugin, "1.2.0", &transport, || async { false }, &cancel).await.is_err());
        plugin["repository"] = json!("https://github.com/acme/limited");
        // Distinguish the cooldown identity from ordinary metadata and artifact requests.
        config["github-token"] = json!("synthetic-limited-identity");
        let expected = chrono::DateTime::from_timestamp(retry_at, 0).unwrap().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for _ in 0..2 {
            let err = store.install(&config, &source, &plugin, "1.2.0", &transport, || async { false }, &active).await.unwrap_err().to_string();
            assert!(err.ends_with(&format!("GitHub API rate limited; retry after {expected}")), "{err}");
        }
        config.as_object_mut().unwrap().remove("github-token");
        plugin = json!({"id":"fixture","version":"v1.2.0","install":{"type":"direct","artifacts":[{"goos":os,"goarch":arch,"url":"https://api.github.com/direct/archive","sha256":format!("{:x}",Sha256::digest(&archive)),"size":archive.len()}]}});
        plugin["repository"] = json!("https://github.com/acme/direct");
        plugin["install"]["unknown"] = json!("discarded");
        plugin["install"]["artifacts"][0]["unknown"] = json!("discarded");
        for requested in ["v", "V"] {
            let (manifest, path) = store.install(&config, &source, &plugin, requested, &transport, || async { false }, &active).await.unwrap();
            assert_eq!(manifest["version"], "1.2.0");
            assert_eq!(manifest["schema_version"], 2);
            assert!(manifest.get("repository").is_none());
            assert!(manifest["install"].get("unknown").is_none());
            assert!(manifest["install"]["artifacts"][0].get("unknown").is_none());
            assert_eq!(std::fs::read(path).unwrap(), native);
        }
        stop.cancel();
        server.await.unwrap();
        let calls = calls.lock().unwrap();
        assert_eq!(calls.iter().filter(|path| path.as_str() == "/repos/acme/latest/releases/latest").count(), 3);
        assert!(!calls.iter().any(|path| path.starts_with("/repos/acme/latest/releases/tags/")));
        for repository in ["alternate", "checksum", "zip", "mismatch"] {
            let first = calls.iter().position(|path| path == &format!("/repos/acme/{repository}/releases/tags/1.2.0")).unwrap();
            let second = calls.iter().position(|path| path == &format!("/repos/acme/{repository}/releases/tags/v1.2.0")).unwrap();
            assert!(first < second);
        }
        assert_eq!(calls.iter().filter(|path| path.starts_with("/repos/acme/limited/")).count(), 1);
        assert!(!calls.iter().any(|path| path == "/repos/acme/cancelled/releases/tags/v1.2.0"));
        assert_eq!(calls.iter().filter(|path| path.as_str() == "/direct/archive").count(), 2);
        for (repository, expected) in [("coalesced", 1), ("handoff", 2), ("dropped", 2), ("follower", 1), ("slot-a", 1), ("slot-b", 1), ("slot-queued", 1), ("cooldown-a", 1), ("cooldown-b", 1), ("cooldown-queued", 0)] {
            assert_eq!(calls.iter().filter(|path| *path == &format!("/repos/acme/{repository}/releases/latest")).count(), expected, "{repository}");
        }
    }).await.unwrap();
}
