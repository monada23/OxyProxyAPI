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
    let output = Command::new("python3")
        .args(["-c", DRIVER, env!("CARGO_BIN_EXE_oxyproxy-api")])
        .arg(directory.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
const DRIVER: &str = r#"
import http.client, http.server, json, os, pathlib, signal, socket, subprocess, sys, threading, time
binary, directory = sys.argv[1:]
root = pathlib.Path(directory)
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
  dir: {root / 'plugins'}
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
for key in ('HOME_JWT','home_jwt','PGSTORE_DSN','pgstore_dsn','OBJECTSTORE_ENDPOINT','objectstore_endpoint','GITSTORE_GIT_URL','gitstore_git_url','DEPLOY','MANAGEMENT_PASSWORD'):
    env.pop(key, None)
child = subprocess.Popen([binary, '-local-model'], cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
def request(method, path, data=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
    try:
        connection.request(method, path, json.dumps(data) if data is not None else None, {'Authorization':'Bearer log-management','Content-Type':'application/json'})
        response = connection.getresponse(); body = response.read()
        assert response.status == 200, (method, path, response.status, body)
        return body
    finally: connection.close()
def infer():
    request('POST', '/v1/chat/completions', {'model':'logging-model','messages':[{'role':'user','content':'hi'}]})
def logs():
    return (root / 'logs/main.log').read_text()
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
    assert 'native app info' in initial, initial
    assert 'native app debug' not in initial and 'native app default debug' not in initial, initial
    assert 'provider=native-fixture' in initial and 'budget=17' in initial and 'reused=true' in initial, initial
    assert 'plugin_id=app-logging' in initial and '[services.rs:' in initial, initial
    line = next(line for line in initial.splitlines() if 'native app info' in line)
    assert '] [--------] ' not in line and 'spoof' not in line, line
    change('debug', True)
    infer()
    enabled = logs()
    assert 'native app debug' in enabled and 'native app default debug' in enabled, enabled
    assert 'native app trace' not in enabled, enabled
    change('debug', False)
    before = logs().count('native app debug')
    infer()
    assert logs().count('native app debug') == before
    # Force rotation to fail twice; it must stay file-selected, not fall through to stdout.
    with (root / 'logs/main.log').open('ab') as file: file.truncate(10 << 20)
    (root / 'logs').rename(root / 'logs-away')
    (root / 'logs').write_text('not a directory')
    infer(); infer()
    (root / 'logs').unlink()
    (root / 'logs-away').rename(root / 'logs')
    infer()
    assert 'native app info' in logs(), 'file writer did not recover'
    change('logging-to-file', False)
    before = logs()
    infer()
    assert logs() == before, 'old file remained selected after reload'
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
