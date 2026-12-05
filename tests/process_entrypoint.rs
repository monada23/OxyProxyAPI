use oxyproxy_api::{
    config::Config,
    runtime::{
        backends::BackendConfig,
        cli::CliOptions,
        process::{argv_enables_bool, bootstrap_config_path, management_base_url},
    },
};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxyproxy-api"));
    for key in [
        "HOME_JWT",
        "home_jwt",
        "PGSTORE_DSN",
        "pgstore_dsn",
        "OBJECTSTORE_ENDPOINT",
        "objectstore_endpoint",
        "GITSTORE_GIT_URL",
        "gitstore_git_url",
        "DEPLOY",
        "MANAGEMENT_PASSWORD",
        "PROCESS_FIXTURE_NATIVE_ENV",
        "PROCESS_FIXTURE_DOTENV",
    ] {
        command.env_remove(key);
    }
    command
}
#[test]
fn executable_help_and_discovery_are_early_modes() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join(".env"), "PGSTORE_DSN=invalid\n").unwrap();
    let output = binary()
        .current_dir(root.path())
        .arg("-help")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("CLIProxyAPI Version:"));
    let help = String::from_utf8_lossy(&output.stderr);
    assert!(help.contains("-codex-login"));
    assert!(!help.contains("-password"));
    let output = binary()
        .current_dir(root.path())
        .args(["discover", "-json", "-tui"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("flag provided but not defined: -tui")
    );
    let output = binary()
        .current_dir(root.path())
        .args(["discover", "-json", "-timeout=1"])
        .output()
        .unwrap();
    let _: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!String::from_utf8_lossy(&output.stdout).contains("CLIProxyAPI Version:"));
}
#[test]
fn startup_resolution_preserves_source_precedence() {
    let args = |values: &[&str]| {
        values
            .iter()
            .map(|value| (*value).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        bootstrap_config_path(
            &args(&["position", "--config=first", "-config=second"]),
            "default",
            Path::new("/cwd")
        ),
        Path::new("first")
    );
    assert!(!argv_enables_bool(
        &args(&["-config", "-discover-json"]),
        "discover-json"
    ));
    assert!(!argv_enables_bool(
        &args(&["position", "-discover-json"]),
        "discover-json"
    ));
    assert!(argv_enables_bool(
        &args(&["--discover-json=true"]),
        "discover-json"
    ));
    let env = BTreeMap::from([
        ("PGSTORE_DSN".to_owned(), "  ".to_owned()),
        ("pgstore_dsn".to_owned(), "postgres://lower".to_owned()),
        ("OBJECTSTORE_ENDPOINT".to_owned(), "s3.test".to_owned()),
    ]);
    assert!(
        matches!(BackendConfig::from_values(false,"auth".into(),"config".into(),|name|env.get(name).cloned()),BackendConfig::Postgres{dsn,..} if dsn=="postgres://lower")
    );
    let config = Config::parse_yaml(b"port: 8443\ntls:\n  enable: true\n").unwrap();
    let options = CliOptions::parse(Vec::new(), &BTreeMap::new()).unwrap();
    assert_eq!(
        management_base_url(&options, &config),
        "http://127.0.0.1:8443"
    );
}
#[cfg(unix)]
struct Running(Child);
#[cfg(unix)]
impl Running {
    fn terminate(mut self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return;
            }
            assert!(Instant::now() < deadline, "child did not drain");
            std::thread::yield_now();
        }
    }
}
#[cfg(unix)]
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[cfg(unix)]
#[test]
fn cloud_standby_is_signal_only_and_does_not_watch_new_config() {
    let directory = tempfile::tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = Running(
        binary()
            .current_dir(directory.path())
            .env("DEPLOY", "cloud")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stderr = child.0.stderr.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(stderr).lines() {
            if line.unwrap().contains("Standing by") {
                sender.send(()).unwrap();
                break;
            }
        }
    });
    receiver.recv_timeout(Duration::from_secs(10)).unwrap();
    std::fs::write(
        directory.path().join("config.yaml"),
        format!(
            "host: 127.0.0.1\nport: {port}\nauth-dir: {}\n",
            directory.path().join("auth").display()
        ),
    )
    .unwrap();
    assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
    assert!(!directory.path().join("auth/oxyproxy.sqlite3").exists());
    child.terminate();
}
#[cfg(unix)]
#[test]
fn actual_server_health_management_and_sigterm_release_state_lock() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = compile_native(directory.path());
    let events = directory.path().join("events");
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    std::fs::write(directory.path().join("config.yaml"),format!("host: 127.0.0.1\nport: {port}\nauth-dir: {}\nremote-management:\n  secret-key: process-secret\n  disable-control-panel: true\n",directory.path().join("auth").display())).unwrap();
    use std::fs::OpenOptions;
    writeln!(OpenOptions::new().append(true).open(directory.path().join("config.yaml")).unwrap(), "plugins:\n  enabled: true\n  dir: {}\n  configs:\n    process-fixture:\n      enabled: true", plugins.display()).unwrap();
    for _ in 0..2 {
        let mut child = Running(
            binary()
                .current_dir(directory.path())
                .env("PROCESS_FIXTURE_LOG", &events)
                .env("PROCESS_FIXTURE_NATIVE_ENV", "external")
                .env("PROCESS_FIXTURE_DOTENV", "visible")
                .env("PROCESS_FIXTURE_LISTEN_PORT", port.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(mut socket) = TcpStream::connect(("127.0.0.1", port)) {
                socket
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                socket
                    .write_all(
                        b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                let mut response = String::new();
                socket.read_to_string(&mut response).unwrap();
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                break;
            }
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "server exited during startup"
            );
            assert!(Instant::now() < deadline, "server never became ready");
            std::thread::yield_now();
        }
        let mut health = TcpStream::connect(("127.0.0.1", port)).unwrap();
        health
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        health
            .write_all(b"HEAD /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        health.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_eq!(response.split_once("\r\n\r\n").unwrap().1, "");
        let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        socket.write_all(b"GET /v0/management/config HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer process-secret\r\nConnection: close\r\n\r\n").unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let mut panel = TcpStream::connect(("127.0.0.1", port)).unwrap();
        panel
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        panel.write_all(b"OPTIONS /management.html HTTP/1.1\r\nHost: localhost\r\nAccess-Control-Request-Headers: X-Fixture\r\nConnection: close\r\n\r\n").unwrap();
        let mut response = String::new();
        panel.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 204"), "{response}");
        assert!(
            response
                .to_lowercase()
                .contains("access-control-allow-origin: *")
        );
        child.terminate();
        let rebound = TcpListener::bind(("127.0.0.1", port)).unwrap();
        drop(rebound);
    }
    let events = std::fs::read_to_string(events).unwrap();
    assert_eq!(
        events
            .lines()
            .filter(|line| *line == "listener-closed")
            .count(),
        2
    );
}

#[cfg(unix)]
#[test]
fn native_bootstrap_flags_run_before_builtin_and_shutdown_once() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = compile_native(directory.path());
    let config = directory.path().join("bootstrap.yaml");
    std::fs::write(&config,format!("port: 8317\nauth-dir: {}\nplugins:\n  enabled: true\n  dir: {}\n  configs:\n    process-fixture:\n      enabled: true\n",directory.path().join("auth").display(),plugins.display())).unwrap();
    let log = directory.path().join("events");
    std::fs::write(
        directory.path().join(".env"),
        "PROCESS_FIXTURE_NATIVE_ENV=dotenv\nPROCESS_FIXTURE_DOTENV=visible\n",
    )
    .unwrap();
    let callback = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/bootstrap", callback.local_addr().unwrap());
    let callback = std::thread::spawn(move || {
        let (mut stream, _) = callback.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = [0; 4096];
        let count = stream.read(&mut request).unwrap();
        assert!(request[..count].starts_with(b"GET /bootstrap HTTP/1.1"));
        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\nnative-bootstrap").unwrap();
    });
    let output = binary()
        .current_dir(directory.path())
        .env("PROCESS_FIXTURE_LOG", &log)
        .env("PROCESS_FIXTURE_NATIVE_ENV", "external")
        .env("PROCESS_FIXTURE_HTTP", url)
        .arg("-config")
        .arg(config)
        .args(["-native-command=false", "-vertex-import=not-a-real-file"])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(7),
        "{}; events: {}",
        String::from_utf8_lossy(&output.stderr),
        std::fs::read_to_string(&log).unwrap_or_default()
    );
    assert!(output.stdout.ends_with(b"native\0out"));
    callback.join().unwrap();
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("auth/native.json")).unwrap())
            .unwrap();
    assert_eq!(saved["access_token"], "fixture");
    assert_eq!(
        std::fs::read_to_string(log).unwrap(),
        "init\nregister\ngetenv\ndotenv\nauth\nhttp\nflags\nexecute\nsave\nplugin.quiesce\nplugin.shutdown\nshutdown\n"
    );
}

#[test]
fn discovery_display_preserves_scoped_addresses_and_safe_labels() {
    use oxyproxy_api::runtime::{discovery::DiscoveredService, process::write_discovery};
    let item = DiscoveredService {
        instance_name: "gateway\tname".into(),
        host: "gateway.local.".into(),
        port: 8317,
        tls: true,
        ipv6: vec!["fe80::1".parse().unwrap(), "2001:db8::1".parse().unwrap()],
        ipv6_zones: BTreeMap::from([("fe80::1".into(), "en0".into())]),
        endpoints: BTreeMap::from([("responses-ws".into(), "/v1/responses".into())]),
        ..Default::default()
    };
    let mut output = Vec::new();
    write_discovery(&[item.clone()], &mut output).unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("gateway name (Product: generic, Version: unknown)"));
    assert!(output.contains("Addresses: 2001:db8::1, fe80::1%en0"));
    assert!(output.contains("wss://[2001:db8::1]:8317/v1/responses"));
    let mut local = item;
    local.ipv6.remove(1);
    let mut output = Vec::new();
    write_discovery(&[local], &mut output).unwrap();
    assert!(
        String::from_utf8(output)
            .unwrap()
            .contains("wss://[fe80::1%25en0]:8317/v1/responses")
    );
}

#[cfg(unix)]
fn compile_native(directory: &Path) -> std::path::PathBuf {
    let plugins = directory.join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let library = plugins.join(format!(
        "process-fixture.{}",
        std::env::consts::DLL_EXTENSION
    ));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/process_entrypoint/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    plugins
}
