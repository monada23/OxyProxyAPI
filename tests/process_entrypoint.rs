use oxyproxy_api::{
    config::Config,
    runtime::{
        backends::{
            BackendConfig,
            git::{GitConfig, GitStore},
        },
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
        "PROCESS_FIXTURE_REQUEST",
        "PROCESS_FIXTURE_EXIT_CODE",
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
    fn wait_output(mut self) -> std::process::Output {
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "child did not finish its CLI command"
            );
            std::thread::yield_now();
        };
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .unwrap();
        std::process::Output {
            status,
            stdout,
            stderr,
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
fn actual_server_health_management_and_sigterm_allow_restart() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join("config.example.yaml")).unwrap();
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
                .args(["-password", "process-password"])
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
        let mut keep_alive = TcpStream::connect(("127.0.0.1", port)).unwrap();
        keep_alive
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        keep_alive.write_all(b"GET /keep-alive HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer process-password\r\nConnection: close\r\n\r\n").unwrap();
        let mut response = String::new();
        keep_alive.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("{\"status\":\"ok\"}"), "{response}");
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
    assert_eq!(events.lines().filter(|line| *line == "shutdown").count(), 2);
    assert!(!events.contains("listener-still-open"), "{events}");
    assert!(
        !events.contains("plugin.quiesce") && !events.contains("plugin.shutdown"),
        "{events}"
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
    // Application logs share stdout and may arrive while plugin shutdown drains tasks.
    let native_output = b"native\0out";
    assert_eq!(
        output
            .stdout
            .windows(native_output.len())
            .filter(|bytes| *bytes == native_output)
            .count(),
        1,
        "stdout: {:?}",
        output.stdout
    );
    callback.join().unwrap();
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("auth/native.json")).unwrap())
            .unwrap();
    assert_eq!(saved["access_token"], "fixture");
    assert_eq!(
        std::fs::read_to_string(log).unwrap(),
        "init\nregister\ngetenv\ndotenv\nauth\nhttp\nflags\nexecute\nsave\nshutdown\n"
    );
}

#[cfg(unix)]
#[test]
fn authoritative_config_selects_builtin_or_accepted_plugin_command() {
    for (case, enabled, selected) in [
        ("host-disabled", false, true),
        ("plugin-disabled", true, false),
        ("changed-config", true, true),
        ("replacement", true, true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let plugins = compile_native(directory.path());
        let replacement = directory.path().join("replacement");
        std::fs::create_dir(&replacement).unwrap();
        let replacement_plugins = if case == "replacement" {
            compile_native(&replacement)
        } else {
            plugins.clone()
        };
        let command_accepted = enabled && selected && case != "replacement";
        let bootstrap = directory.path().join("bootstrap.yaml");
        std::fs::write(
            &bootstrap,
            format!(
                "port: 8317\nauth-dir: {}\nplugins:\n  enabled: true\n  dir: {}\n  configs:\n    process-fixture:\n      enabled: true\n",
                directory.path().join("bootstrap-auth").display(),
                plugins.display(),
            ),
        )
        .unwrap();
        let remote = directory.path().join("remote.git");
        git2::Repository::init_bare(&remote).unwrap();
        let store = GitStore::open(GitConfig {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: directory.path().join("seed"),
        })
        .unwrap();
        store
            .save_config(
                format!(
                    "port: 8317\noauth-model-alias:\n  claude:\n    - name: native-model\n      alias: public-model\nplugins:\n  enabled: {enabled}\n  dir: {}\n  configs:\n    process-fixture:\n      enabled: {selected}\n      accepted: true\n",
                    replacement_plugins.display(),
                )
                .as_bytes(),
            )
            .unwrap();
        drop(store);
        let account_path = directory.path().join("vertex.json");
        std::fs::write(
            &account_path,
            serde_json::to_vec(&serde_json::json!({
                "type": "service_account",
                "project_id": "cli-lifecycle",
                "client_email": "cli@example.test",
                "private_key": include_str!("fixtures/server-key.pem"),
            }))
            .unwrap(),
        )
        .unwrap();
        let log = directory.path().join("events");
        let request_path = directory.path().join("request.json");
        let output = binary()
            .current_dir(directory.path())
            .env("GITSTORE_GIT_URL", &remote)
            .env("GITSTORE_GIT_BRANCH", "main")
            .env("GITSTORE_LOCAL_PATH", directory.path().join("selected"))
            .env("PROCESS_FIXTURE_LOG", &log)
            .env("PROCESS_FIXTURE_REQUEST", &request_path)
            .env("PROCESS_FIXTURE_NATIVE_ENV", "external")
            .env("PROCESS_FIXTURE_DOTENV", "visible")
            .arg("-config")
            .arg(bootstrap)
            .args(["-native-command=false", "-local-model", "-vertex-import"])
            .arg(account_path)
            .output()
            .unwrap();
        let events = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            output.status.code(),
            Some(if command_accepted { 7 } else { 0 }),
            "{case}: {}; events: {events}",
            String::from_utf8_lossy(&output.stderr),
        );
        assert_eq!(events.lines().filter(|line| *line == "flags").count(), 1);
        assert_eq!(
            events.lines().filter(|line| *line == "shutdown").count(),
            usize::from(!command_accepted)
        );
        let auth_dir = directory.path().join("selected/gitstore/auths");
        let saved_name = if command_accepted {
            assert_eq!(events.lines().filter(|line| *line == "init").count(), 1);
            assert!(
                events.contains("flags\nreconfigure\nexecute-accepted\nsave\n"),
                "{events}"
            );
            assert!(events.ends_with("save\nshutdown-accepted\n"), "{events}");
            let request: serde_json::Value =
                serde_json::from_slice(&std::fs::read(request_path).unwrap()).unwrap();
            assert_eq!(
                request["Host"]["OAuthModelAlias"],
                serde_json::json!({"claude": [{"Name": "native-model", "Alias": "public-model"}]}),
            );
            assert_eq!(
                request["TriggeredFlags"]["native-command"]["Value"],
                "false"
            );
            assert_eq!(
                request["Host"]["AuthDir"],
                auth_dir.to_string_lossy().as_ref()
            );
            assert!(
                output
                    .stdout
                    .windows(b"native\0out".len())
                    .any(|bytes| bytes == b"native\0out")
            );
            "native.json"
        } else {
            if case == "replacement" {
                assert_eq!(events.lines().filter(|line| *line == "init").count(), 2);
                assert!(!events.contains("execute"), "{events}");
                assert!(events.ends_with("shutdown-accepted\n"), "{events}");
            } else {
                assert_eq!(
                    events,
                    "init\nregister\ngetenv\ndotenv\nauth\nflags\nshutdown\n"
                );
            }
            assert!(
                String::from_utf8_lossy(&output.stdout)
                    .contains("Authentication saved to vertex-cli-lifecycle.json")
            );
            "vertex-cli-lifecycle.json"
        };
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(auth_dir.join(saved_name)).unwrap()).unwrap();
        if command_accepted {
            assert_eq!(saved["access_token"], "fixture");
        } else {
            assert_eq!(saved["type"], "vertex");
            assert_eq!(saved["project_id"], "cli-lifecycle");
        }
        let remote = git2::Repository::open_bare(&remote).unwrap();
        let tree = remote
            .find_reference("refs/heads/main")
            .unwrap()
            .peel_to_commit()
            .unwrap()
            .tree()
            .unwrap();
        let blob = remote
            .find_blob(
                tree.get_path(Path::new(&format!("auths/{saved_name}")))
                    .unwrap()
                    .id(),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(blob.content()).unwrap(),
            saved
        );
    }
}

#[cfg(unix)]
#[test]
fn cloud_port_zero_commands_keep_their_exit_code_through_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = compile_native(directory.path());
    let config = directory.path().join("config.yaml");
    std::fs::write(&config, format!("port: 0\nauth-dir: {}\nplugins:\n  enabled: true\n  dir: {}\n  configs:\n    process-fixture:\n      enabled: true\n", directory.path().join("auth").display(), plugins.display())).unwrap();
    for exit_code in [0, 7] {
        let log = directory.path().join(format!("events-{exit_code}"));
        let output = Running(
            binary()
                .current_dir(directory.path())
                .env("DEPLOY", "cloud")
                .env("PROCESS_FIXTURE_LOG", &log)
                .env("PROCESS_FIXTURE_NATIVE_ENV", "external")
                .env("PROCESS_FIXTURE_DOTENV", "visible")
                .env("PROCESS_FIXTURE_EXIT_CODE", exit_code.to_string())
                .args([
                    "-config",
                    config.to_str().unwrap(),
                    "-native-command=false",
                    "-local-model",
                ])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
        .wait_output();
        assert_eq!(
            output.status.code(),
            Some(exit_code),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events = std::fs::read_to_string(log).unwrap();
        assert_eq!(
            events,
            "init\nregister\ngetenv\ndotenv\nauth\nflags\nexecute\nsave\nshutdown\n"
        );
        let saved: serde_json::Value = serde_json::from_slice(
            &std::fs::read(directory.path().join("auth/native.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["access_token"], "fixture");
    }
}

#[cfg(unix)]
#[test]
fn cloud_valid_port_zero_config_remains_signal_only_standby() {
    let directory = tempfile::tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let config = directory.path().join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "host: 192.0.2.1\nport: 0\nauth-dir: {}\n",
            directory.path().join("auth").display()
        ),
    )
    .unwrap();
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
        config,
        format!(
            "host: 127.0.0.1\nport: {port}\nauth-dir: {}\n",
            directory.path().join("auth").display()
        ),
    )
    .unwrap();
    assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
    child.terminate();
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
