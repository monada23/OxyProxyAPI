#[cfg(unix)]
#[test]
fn child_tui_switches_locale_and_restores_pty_after_remote_quit_and_standalone_cancel() {
    const PTY_DRIVER: &str = r#"
import http.server, json, os, pty, re, select, signal, socket, struct, subprocess, sys, tempfile, termios, time, fcntl

binary, root, secret_hash = sys.argv[1:]
os.makedirs(root, exist_ok=True)

class Management(http.server.BaseHTTPRequestHandler):
    paths = []
    completed = []
    authorizations = []
    def do_GET(self):
        self.paths.append(self.path)
        body = b'{"files":[]}' if self.path == '/v8/management/credentials' else b'{}'
        self.authorizations.append(self.headers.get('Authorization'))
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()
        self.completed.append(self.path)
    def log_message(self, *_):
        pass

def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]

def launch(args, ready, stop):
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 24, 80, 0, 0))
    original = termios.tcgetattr(slave)
    env = os.environ.copy()
    for key in ('HOME_JWT', 'home_jwt', 'PGSTORE_DSN', 'pgstore_dsn', 'OBJECTSTORE_ENDPOINT', 'objectstore_endpoint', 'DEPLOY', 'MANAGEMENT_PASSWORD'):
        env.pop(key, None)
    env.update({'TERM': 'xterm-256color', 'HOME': root})
    process = subprocess.Popen(args, stdin=slave, stdout=slave, stderr=slave, cwd=root, env=env, close_fds=True)
    os.set_blocking(master, False)
    output = bytearray()
    deadline = time.monotonic() + 25
    try:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError('TUI child exited before becoming interactive: ' + bytes(output).decode(errors='replace'))
            try:
                chunk = os.read(master, 65536)
                if chunk:
                    output.extend(chunk)
            except BlockingIOError:
                pass
            except OSError:
                pass
            current = termios.tcgetattr(slave)
            raw = not current[3] & termios.ICANON and not current[3] & termios.ECHO
            entered = b'\x1b[?1049h' in output
            if raw and entered and ready(output):
                break
            select.select([master], [], [], 0.02)
        else:
            raise AssertionError(f'TUI did not enter interactive mode: raw={raw}, alternate={entered}, ready={ready(output)}, bytes={len(output)}')
        # A terminal keeps consuming output while the child serves HTTP and shuts down.
        drained = __import__('threading').Event()
        def drain():
            while not drained.is_set():
                if select.select([master], [], [], 0.02)[0]:
                    try:
                        output.extend(os.read(master, 65536))
                    except (BlockingIOError, OSError):
                        pass
        reader = __import__('threading').Thread(target=drain)
        reader.start()
        try:
            stop(process, master, output)
            status = process.wait(timeout=15)
        finally:
            drained.set()
            reader.join()
        while True:
            try:
                chunk = os.read(master, 65536)
                if not chunk:
                    break
                output.extend(chunk)
            except (BlockingIOError, OSError):
                break
        if status != 0:
            raise AssertionError(f'TUI exited {status}: ' + bytes(output).decode(errors='replace'))
        if termios.tcgetattr(slave) != original:
            raise AssertionError('TUI did not restore original PTY termios settings')
        if b'\x1b[?1049h' not in output or b'\x1b[?1049l' not in output:
            raise AssertionError('TUI did not enter and leave the alternate screen')
        text = bytes(output)
        preamble, _, screen = text.partition(b'\x1b[?1049h')
        if b'CLIProxyAPI Version:' not in preamble:
            raise AssertionError('source-compatible version banner missing before TUI entry')
        for leaked in (b'TUI error:', b'proxy service error:', b'CLIProxyAPI Version:'):
            if leaked in screen:
                raise AssertionError('normal output leaked into the TUI PTY: ' + repr(leaked))
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
        os.close(slave)

def wait_text(output, text, after=0):
    expected = ''.join(text.split())
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        rendered = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', bytes(output)[after:].decode(errors='replace'))
        if expected in ''.join(rendered.split()):
            return
        time.sleep(0.02)
    raise AssertionError('TUI did not render ' + repr(text) + ': ' + repr(rendered[-2000:]))

server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Management)
server_thread = __import__('threading').Thread(target=server.serve_forever, daemon=True)
server_thread.start()
base = f'http://127.0.0.1:{server.server_port}'
remote_auth = os.path.join(root, 'remote-auth')
os.makedirs(remote_auth, exist_ok=True)
remote_config = os.path.join(root, 'remote.yaml')
with open(remote_config, 'w', encoding='utf-8') as stream:
    stream.write(f'port: 0\nauth-dir: {remote_auth!r}\n')
remote_args = [binary, '-tui', '-management-base-url', base, '-password', 'fixture', '-config', remote_config]
def remote_ready(_):
    return True
def quit_remote(process, master, output):
    wait_text(output, 'Connect Management API')
    mark = len(output)
    os.write(master, b'L')
    wait_text(output, '连接管理 API', mark)
    # Uppercase L is global even at the password prompt; lowercase l is text.
    os.write(master, b'l\r')
    wait_text(output, '已连接', mark)
    if 'Bearer fixturel' not in Management.authorizations:
        raise AssertionError('locale switch changed password text or swallowed lowercase l')
    mark = len(output)
    os.write(master, b'L')
    wait_text(output, 'Connected', mark)
    mark = len(output)
    os.write(master, b'\t')
    wait_text(output, 'Configuration', mark)
    mark = len(output)
    os.write(master, b'L')
    wait_text(output, '服务器', mark)
    os.write(master, b'q')
launch(remote_args, remote_ready, quit_remote)

port_number = port()
config = os.path.join(root, 'standalone.yaml')
auth_dir = os.path.join(root, 'auth')
with open(config, 'w', encoding='utf-8') as stream:
    stream.write(f'host: 127.0.0.1\nport: {port_number}\nauth-dir: {auth_dir!r}\nlogging-to-file: false\nremote-management:\n  secret-key: {secret_hash}\n  disable-auto-update-panel: true\n')
standalone_args = [binary, '-tui', '-standalone', '-local-model', '-password', 'fixture', '-config', config]
def standalone_ready(_):
    return True
def cancel_standalone(process, master, output):
    # Verify that --standalone launched its embedded management server before cancellation.
    # Locale is process-local: the next launch starts in English again.
    wait_text(output, 'Current Config')
    import urllib.request
    request = urllib.request.Request(f'http://127.0.0.1:{port_number}/v8/management/config', headers={'Authorization': 'Bearer fixture'})
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(request, timeout=0.2) as response:
                if response.status == 200:
                    break
        except Exception:
            time.sleep(0.02)
    else:
        raise AssertionError('standalone TUI did not start its embedded management server')
    process.send_signal(signal.SIGTERM)

launch(standalone_args, standalone_ready, cancel_standalone)
server.shutdown()
server.server_close()
"#;
    let directory = tempfile::tempdir().unwrap();
    let binary = directory.path().join("oxyproxy-api");
    std::fs::copy(env!("CARGO_BIN_EXE_oxyproxy-api"), &binary).unwrap();
    let output = std::process::Command::new("python3")
        .arg("-c")
        .arg(PTY_DRIVER)
        .arg(binary)
        .arg(directory.path())
        .arg(bcrypt::hash("fixture", 4).unwrap())
        .output()
        .expect("python3 with the standard-library pty module is required");
    assert!(
        output.status.success(),
        "PTY acceptance failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
