#[cfg(unix)]
#[test]
fn native_host_log_reaches_real_process_sinks_and_tracks_config_reload() {
    use std::process::Command;
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/process_entrypoint/app_logging.c")
        .arg("-o")
        .arg(plugins.join(format!("app-logging.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    for scenario in [
        "auth-fallback",
        "existing-logs",
        "uppercase",
        "lowercase",
        "blank-uppercase",
        "uppercase-priority",
    ] {
        let root = directory.path().join(scenario);
        std::fs::create_dir(&root).unwrap();
        let output = Command::new("python3")
            .args(["-c", DRIVER, env!("CARGO_BIN_EXE_oxyproxy-api")])
            .arg(&root)
            .arg(&plugins)
            .arg(scenario)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{scenario}: stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(unix)]
const DRIVER: &str = r#"
import http.client, http.server, json, os, pathlib, signal, socket, subprocess, sys, threading, time
binary, directory, plugins, scenario = sys.argv[1:]
root = pathlib.Path(directory)
log_directory = root / 'auth/logs'
if scenario == 'existing-logs':
    log_directory = root / 'logs'
    log_directory.mkdir()
elif scenario not in ('auth-fallback', 'existing-logs'):
    log_directory = root / 'writable/logs'
class Provider(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        body = json.dumps({'id':'fixture', 'object':'chat.completion', 'model':'logging-model', 'choices':[{'index':0,'message':{'role':'assistant','content':'ok'},'finish_reason':'stop'}], 'usage':{'prompt_tokens':1,'completion_tokens':1,'total_tokens':2}}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *_): pass
upstream = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Provider)
thread = threading.Thread(target=upstream.serve_forever, daemon=True)
thread.start()
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
(root / 'config.yaml').write_text(f'''host: 127.0.0.1
port: {port}
auth-dir: {root / 'auth'}
logging-to-file: true
debug: false
remote-management:
  secret-key: log-management
  disable-control-panel: true
plugins:
  enabled: true
  dir: {plugins}
  configs:
    app-logging:
      enabled: true
openai-compatibility:
  - name: logging-provider
    base-url: http://127.0.0.1:{upstream.server_port}/v1
    api-key-entries:
      - api-key: upstream-secret-never-in-app-log
    models:
      - name: logging-model
''')
env = os.environ.copy()
for key in ('HOME_JWT','home_jwt','PGSTORE_DSN','pgstore_dsn','OBJECTSTORE_ENDPOINT','objectstore_endpoint','GITSTORE_GIT_URL','gitstore_git_url','DEPLOY','MANAGEMENT_PASSWORD','WRITABLE_PATH','writable_path'):
    env.pop(key, None)
if scenario in ('uppercase', 'uppercase-priority'):
    env['WRITABLE_PATH'] = '  ' + str(root / 'not-created/../writable') + '  '
if scenario in ('lowercase', 'blank-uppercase'):
    env['writable_path'] = '  ' + str(root / 'writable') + '  '
if scenario == 'blank-uppercase':
    env['WRITABLE_PATH'] = '  '
if scenario == 'uppercase-priority':
    env['writable_path'] = str(root / 'wrong-writable')
child = subprocess.Popen([binary, '-local-model'], cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
def request(method, path, data=None, statuses=(200,)):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
    try:
        connection.request(method, path, json.dumps(data) if data is not None else None, {'Authorization':'Bearer log-management','Content-Type':'application/json'})
        response = connection.getresponse(); body = response.read()
        assert response.status in statuses, (method, path, response.status, body)
        return body
    finally: connection.close()
def infer():
    request('POST', '/v1/chat/completions', {'model':'logging-model','messages':[{'role':'user','content':'hi'}]})
def logs():
    return (log_directory / 'main.log').read_text()
def change(name, value):
    request('PUT', '/v0/management/' + name, {'value':value})
try:
    deadline = time.monotonic() + 15
    while True:
        assert child.poll() is None, 'server exited before ready'
        try: request('GET', '/healthz'); break
        except (OSError, http.client.HTTPException):
            assert time.monotonic() < deadline, 'server did not start'
    infer()
    initial = logs()
    assert (root / 'logs').exists() == (scenario == 'existing-logs')
    assert not (root / 'wrong-writable').exists()
    if scenario not in ('auth-fallback', 'existing-logs'):
        assert not (root / 'auth/logs').exists()
    assert 'native app info' in initial, initial
    assert 'native app debug' not in initial and 'native app default debug' not in initial, initial
    assert 'provider=native-fixture' in initial and 'budget=17' in initial and 'reused=true' in initial, initial
    assert 'plugin_id=app-logging' in initial and '[services.rs:' in initial, initial
    line = next(line for line in initial.splitlines() if 'native app info' in line)
    assert '] [--------] ' not in line and 'spoof' not in line, line
    change('debug', True)
    deadline = time.monotonic() + 5
    while True:
        infer()
        enabled = logs()
        if 'native app debug' in enabled: break
        assert time.monotonic() < deadline, 'debug configuration was not adopted'
    assert 'native app debug' in enabled and 'native app default debug' in enabled, enabled
    assert 'native app trace' not in enabled, enabled
    change('debug', False)
    deadline = time.monotonic() + 5
    while True:
        before = logs().count('native app debug')
        infer()
        if logs().count('native app debug') == before: break
        assert time.monotonic() < deadline, 'debug disable was not adopted'
    # Force rotation to fail twice; it must stay file-selected, not fall through to stdout.
    with (log_directory / 'main.log').open('ab') as file: file.truncate(10 << 20)
    moved = log_directory.with_name('logs-away')
    log_directory.rename(moved)
    log_directory.write_text('not a directory')
    infer(); infer()
    log_directory.unlink()
    moved.rename(log_directory)
    infer()
    assert 'native app info' in logs(), 'file writer did not recover'
    change('logging-to-file', False)
    deadline = time.monotonic() + 5
    while True:
        body = request('GET', '/v8/management/observability/logs?limit=1', statuses=(200, 400))
        if json.loads(body) == {'error':'logging to file disabled'}: break
        assert time.monotonic() < deadline, 'file logging disable was not adopted'
    before = logs()
    infer()
    assert logs() == before
    child.send_signal(signal.SIGTERM)
    stdout, stderr = child.communicate(timeout=15)
    assert child.returncode == 0, stderr.decode(errors='replace')
    assert stdout.count(b'native app info') == 1, stdout.decode(errors='replace')
    assert b'native bootstrap log' in stdout, 'startup logging was not ephemeral stdout'
    combined = stdout + stderr + initial.encode() + enabled.encode() + logs().encode()
    for secret in (b'do-not-log-token', b'do-not-log-header', b'do-not-log-context', b'upstream-secret-never-in-app-log', b'spoof'):
        assert secret not in combined, secret
finally:
    if child.poll() is None: child.kill(); child.wait()
    upstream.shutdown(); upstream.server_close()
"#;

#[test]
fn embedding_subscriber_is_not_replaced_or_bound() {
    use oxyproxy_api::logging::tracing::install_process_tracing;
    tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
    assert!(!install_process_tracing());
    assert!(!install_process_tracing());
    tracing::dispatcher::get_default(|dispatch| {
        assert!(dispatch.is::<tracing_subscriber::Registry>());
    });
}

#[test]
fn log_directory_resolution_checks_existing_logs_without_creating_them() {
    use oxyproxy_api::logging::resolve_log_directory;
    use std::{fs, path::Path, process::Command};

    const CHILD: &str = "OXY_TEST_LOG_DIRECTORY_RESOLVER_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let directory = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "log_directory_resolution_checks_existing_logs_without_creating_them",
            ])
            .env(CHILD, "1")
            .current_dir(directory.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let logs = Path::new("logs");
    let auth = Path::new("auth");
    assert_eq!(resolve_log_directory(None, auth), auth.join("logs"));
    assert!(!logs.exists());
    assert!(!auth.exists());
    assert_eq!(resolve_log_directory(None, Path::new("")), logs);
    assert!(!logs.exists());

    fs::write(logs, b"not a directory").unwrap();
    assert_eq!(resolve_log_directory(None, auth), auth.join("logs"));
    assert_eq!(fs::read(logs).unwrap(), b"not a directory");
    fs::remove_file(logs).unwrap();
    fs::create_dir(logs).unwrap();
    assert_eq!(resolve_log_directory(None, auth), logs);
    assert_eq!(fs::read_dir(logs).unwrap().count(), 0);

    let writable = Path::new("writable");
    assert_eq!(
        resolve_log_directory(Some(writable), auth),
        writable.join("logs")
    );
    assert!(!writable.exists());
    assert_eq!(
        resolve_log_directory(Some(Path::new("missing/../writable")), auth),
        writable.join("logs")
    );
    assert_eq!(resolve_log_directory(Some(Path::new("")), auth), logs);
}

#[tokio::test]
async fn explicit_log_directory_overrides_writable_path_at_startup_and_reload() {
    use oxyproxy_api::{
        config::Config,
        runtime::{
            assembly::{Application, ApplicationOptions},
            backends::BackendConfig,
        },
    };
    use std::{fs, time::Duration};

    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth");
    let explicit = root.path().join("explicit-logs");
    let writable = root.path().join("writable");
    let path = root.path().join("config.yaml");
    let bytes = format!(
        "port: 8317\nauth-dir: {}\nlogging-to-file: true\nrequest-log: true\nkv-store: {{disabled: true}}\n",
        auth.display()
    );
    fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(bytes.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: auth.clone(),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(explicit.clone()),
            writable_path: Some(writable.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    app.app_logger.write_line(b"before reload\n").unwrap();
    app.management_commit_config(None, format!("{bytes}debug: true\n").as_bytes())
        .await
        .unwrap();
    app.reload().await.unwrap();
    app.app_logger.write_line(b"after reload\n").unwrap();
    let capture = app
        .logger
        .begin(oxyproxy_api::logging::RequestInfo::new(
            "/v1/responses".into(),
            "POST".into(),
            http::HeaderMap::new(),
            "directory-test".into(),
        ))
        .unwrap()
        .unwrap();
    capture.request_body_complete();
    capture.response_metadata(502, &http::HeaderMap::new());
    let request_path = app.logger.finish(&capture).await.unwrap().unwrap();
    assert_eq!(request_path.parent(), Some(explicit.as_path()));
    assert_eq!(
        fs::read_to_string(explicit.join("main.log")).unwrap(),
        "before reload\nafter reload\n"
    );
    assert!(!writable.exists());
    assert!(!auth.join("logs").exists());
    app.shutdown().await.unwrap();
}
