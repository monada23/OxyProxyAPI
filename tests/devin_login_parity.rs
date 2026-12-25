#[cfg(unix)]
#[test]
fn isolated_devin_cli_and_management_login_records() {
    use btls::{
        asn1::Asn1Time,
        bn::BigNum,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        x509::{
            X509, X509NameBuilder,
            extension::{BasicConstraints, SubjectAlternativeName},
        },
    };
    let directory = tempfile::tempdir().unwrap();
    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "Devin login loopback fixture")
        .unwrap();
    let name = name.build();
    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    cert.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap())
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
            .dns("api.devin.ai")
            .dns("server.codeium.com")
            .build(&cert.x509v3_context(None, None))
            .unwrap(),
    )
    .unwrap();
    cert.sign(&key, MessageDigest::sha256()).unwrap();
    std::fs::write(
        directory.path().join("ca.pem"),
        cert.build().to_pem().unwrap(),
    )
    .unwrap();
    std::fs::write(
        directory.path().join("key.pem"),
        key.private_key_to_pem_pkcs8().unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new("python3")
        .args(["-c", DRIVER, env!("CARGO_BIN_EXE_oxyproxy-api")])
        .arg(directory.path())
        .output()
        .expect("python3 with standard-library SSL is required");
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
const DRIVER: &str = r#"
import hashlib, http.client, http.server, json, os, pathlib, queue, signal, socket, ssl, subprocess, sys, threading, time, urllib.parse
binary, directory = sys.argv[1:]
root = pathlib.Path(directory)
token = 'devin-session-token$eyJ.fixture.token'
status_path = '/exa.seat_management_pb.SeatManagementService/GetUserStatus'

def varint(value):
    result = bytearray()
    while value > 127:
        result.append((value & 127) | 128); value >>= 7
    result.append(value)
    return bytes(result)
def number(field, value): return varint(field << 3) + varint(value)
def blob(field, value):
    if isinstance(value, str): value = value.encode()
    return varint((field << 3) | 2) + varint(len(value)) + value
plan = blob(1, blob(2, 'Pro') + blob(33, blob(4, 'status-org')))
plan += blob(2, number(1, 1700000000)) + blob(3, number(1, 1702592000))
plan += number(14, 75) + number(15, 50) + number(17, 1700086400) + number(18, 1700604800)
status_body = blob(1, blob(3, 'status-user') + blob(7, 'fixture@example.invalid') + blob(13, plan) + blob(36, 'status-id'))
fixture = {'mode':'ok', 'requests':[]}
errors = queue.Queue()
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(root / 'ca.pem', root / 'key.pem')

class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self): self.respond()
    def do_POST(self): self.respond()
    def respond(self):
        try:
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            fixture['requests'].append((self.command, self.path, body))
            mode = fixture['mode']
            code, content_type = 200, 'application/json'
            if self.path == '/auth/cli/token':
                parsed = json.loads(body)
                assert parsed['code'] == 'fixture-code', parsed
                assert len(parsed['code_verifier']) == 86, parsed
                assert self.headers['Content-Type'] == 'application/json'
                payload = json.dumps({'token':'eyJ.fixture.token'}).encode()
            elif self.path == '/v3/self':
                assert self.headers['Authorization'] == 'Bearer ' + token
                if mode in ('failed', 'profile-failed'):
                    code, payload = 503, b'{}'
                else:
                    name = '../../outside/account' if mode == 'unsafe' else 'profile-user'
                    payload = json.dumps({'user_name':name, 'user_id':'profile-id', 'org_id':'profile-org'}).encode()
            elif self.path == status_path:
                assert self.headers['Authorization'] == 'Basic ' + token + '-' + token
                assert self.headers['Content-Type'] == 'application/proto'
                assert self.headers['Connect-Protocol-Version'] == '1'
                assert token.encode() in body
                content_type = 'application/proto'
                code, payload = (503, b'failed') if mode == 'failed' else (200, status_body)
            else:
                raise AssertionError('unexpected upstream path ' + self.path)
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(payload)))
            self.send_header('Connection', 'close')
            self.end_headers()
            self.wfile.write(payload)
        except Exception as error:
            errors.put(error)
            raise
    def log_message(self, *_): pass
class Proxy(http.server.BaseHTTPRequestHandler):
    def do_CONNECT(self):
        if self.path == 'registry.npmjs.org:443':
            self.send_error(502); return
        try:
            assert self.path in ('api.devin.ai:443', 'server.codeium.com:443'), self.path
            self.send_response(200); self.end_headers()
            with context.wrap_socket(self.connection, server_side=True) as stream:
                Origin(stream, self.client_address, self.server)
            self.close_connection = True
        except Exception as error:
            errors.put(error)
            raise
    def log_message(self, *_): pass
proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
threading.Thread(target=proxy.serve_forever, daemon=True).start()
proxy_url = f'http://127.0.0.1:{proxy.server_port}'
env = os.environ.copy()
for name in list(env):
    if name.lower() in ('home_jwt','pgstore_dsn','objectstore_endpoint','gitstore_git_url','deploy','management_password','http_proxy','https_proxy','all_proxy','no_proxy'):
        env.pop(name)
env.update(SSL_CERT_FILE=str(root / 'ca.pem'), HOME=str(root), NO_PROXY='')
browser_bin = root / 'browser-bin'
browser_bin.mkdir()
for command in ('open', 'xdg-open'):
    executable = browser_bin / command
    executable.write_text('#!/bin/sh\nexit 0\n')
    executable.chmod(0o700)
env['PATH'] = str(browser_bin) + os.pathsep + env.get('PATH', '')

def configuration(folder, port=0):
    folder.mkdir()
    config = folder / 'config.yaml'
    config.write_text(f'''host: 127.0.0.1
port: {port}
auth-dir: {folder / 'auth'}
proxy-url: {proxy_url}
remote-management:
  secret-key: fixture-management
  disable-control-panel: true
plugins:
  enabled: false
''')
    return config

def spawn(folder, args):
    child = subprocess.Popen([binary, '-local-model', '-config', str(folder / 'config.yaml')] + args,
        cwd=folder, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    lines, output = queue.Queue(), []
    def read_output():
        for line in child.stdout:
            output.append(line)
            lines.put(line.decode(errors='replace').strip())
        lines.put(None)
    reader = threading.Thread(target=read_output, daemon=True); reader.start()
    return child, reader, lines, output

def finish(child, reader, output):
    try:
        child.wait(timeout=8)
        reader.join(timeout=2)
        stderr = child.stderr.read().decode(errors='replace')
        assert child.returncode == 0, (child.returncode, b''.join(output), stderr)
        assert token not in b''.join(output).decode(errors='replace') + stderr
        if not errors.empty(): raise errors.get()
    finally:
        if child.poll() is None: child.kill(); child.wait()

def login(name, pasted, mode='ok', success=True, cancel=False):
    folder = root / name
    configuration(folder)
    fixture.update(mode=mode, requests=[])
    # A headless login must not attempt to bind even an explicitly occupied callback port.
    with socket.socket() as occupied:
        occupied.bind(('127.0.0.1', 0)); occupied.listen()
        child, reader, lines, output = spawn(folder, ['-devin-login', '-no-browser', '-oauth-callback-port', str(occupied.getsockname()[1])])
        try:
            while True:
                line = lines.get(timeout=8)
                assert line is not None, b''.join(output)
                if line.startswith('https://app.devin.ai/'):
                    query = urllib.parse.parse_qs(urllib.parse.urlsplit(line).query)
                    assert 'redirect_uri' not in query, query
                    assert query['cli_pkce_marker'] == ['1'], query
                    assert query['code_challenge_method'] == ['S256'], query
                    state = query['state'][0]
                    break
            if cancel:
                child.send_signal(signal.SIGINT)
            else:
                child.stdin.write((pasted(state) + '\n').encode()); child.stdin.flush(); child.stdin.close()
            finish(child, reader, output)
        finally:
            if child.poll() is None: child.kill(); child.wait()
    records = list((folder / 'auth').glob('*.json'))
    if not success or cancel:
        assert not records, records
        assert not fixture['requests'], fixture['requests']
        return
    assert len(records) == 1, records
    value = json.loads(records[0].read_text())
    assert value['type'] == 'devin' and value['session_token'] == token
    assert value['api_key'] == token and value['auth_kind'] == 'oauth'
    assert value['base_url'] == 'https://server.codeium.com'
    assert value['quota_observed_at'] and value['last_refresh']
    return records[0].name, value, [path for _, path, _ in fixture['requests']]

def assert_enriched(value, user='profile-user', user_id='profile-id', org='profile-org'):
    assert value['user_name'] == user and value['user_id'] == user_id and value['org_id'] == org, value
    assert value['email'] == 'fixture@example.invalid' and value['plan'] == 'Pro', value
    assert value['quota_signals'] == {
        'plan':'Pro', 'daily_quota_remaining_percent':'75%', 'weekly_quota_remaining_percent':'50%',
        'daily_quota_reset_at':'2023-11-15T22:13:20+00:00', 'weekly_quota_reset_at':'2023-11-21T22:13:20+00:00',
        'plan_start':'2023-11-14T22:13:20+00:00', 'plan_end':'2023-12-14T22:13:20+00:00'}, value

try:
    name, value, paths = login('token', lambda _: ' "' + token + '" ')
    assert name == 'devin-profile-user.json', name
    assert paths == ['/v3/self', status_path], paths
    assert_enriched(value)
    name, value, paths = login('code', lambda _: 'fixture-code')
    assert paths == ['/auth/cli/token', '/v3/self', status_path], paths
    assert value['raw_token'] == 'eyJ.fixture.token'
    assert_enriched(value)
    name, value, paths = login('callback', lambda state: 'http://127.0.0.1/callback?code=fixture-code&state=' + state)
    assert_enriched(value)
    login('mismatch', lambda _: 'http://127.0.0.1/callback?code=fixture-code&state=wrong', success=False)
    login('rejected', lambda _: '?error=access_denied&error_description=secret', success=False)
    login('empty', lambda _: '', success=False)
    login('cancel', lambda _: '', cancel=True)
    name, value, paths = login('fallback', lambda _: token, mode='profile-failed')
    assert name == 'devin-status-user.json', name
    assert_enriched(value, 'status-user', 'status-id', 'status-org')
    name, value, paths = login('best-effort', lambda _: token, mode='failed')
    assert name == 'devin-user-' + hashlib.sha256(token.encode()).hexdigest()[:16] + '.json', name
    assert value['quota_signals'] == {} and value['user_name'] == '', value
    name, value, paths = login('unsafe', lambda _: token, mode='unsafe')
    assert name == 'devin-user-' + hashlib.sha256(b'../../outside/account').hexdigest()[:16] + '.json', name

    # The browser path still validates state, releases its listener, and uses a loopback redirect.
    folder = root / 'browser'
    configuration(folder)
    fixture.update(mode='ok', requests=[])
    child, reader, lines, output = spawn(folder, ['-devin-login'])
    try:
        while True:
            line = lines.get(timeout=8)
            assert line is not None, b''.join(output)
            if line.startswith('https://app.devin.ai/'):
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(line).query)
                redirect = urllib.parse.urlsplit(query['redirect_uri'][0])
                state = query['state'][0]
                break
        assert redirect.hostname == '127.0.0.1' and redirect.port > 0 and redirect.path == '/callback'
        assert 'cli_pkce_marker' not in query
        def callback(state):
            connection = http.client.HTTPConnection(redirect.hostname, redirect.port, timeout=2)
            try:
                connection.request('GET', redirect.path + '?' + urllib.parse.urlencode({'code':'fixture-code', 'state':state}))
                response = connection.getresponse(); response.read()
                return response.status
            finally: connection.close()
        assert callback('wrong') == 400
        assert not fixture['requests']
        assert callback(state) == 200
        finish(child, reader, output)
        value = json.loads((folder / 'auth/devin-profile-user.json').read_text())
        assert_enriched(value)
        with socket.socket() as probe:
            assert probe.connect_ex(('127.0.0.1', redirect.port)) != 0, 'callback listener survived login'
    finally:
        if child.poll() is None: child.kill(); child.wait()

    # Exercise the management consumer of the same exchange/record builder over loopback.
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
    folder = root / 'management'
    configuration(folder, port)
    fixture.update(mode='ok', requests=[])
    child, reader, lines, output = spawn(folder, [])
    def request(path, payload=None):
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=2)
        try:
            connection.request('GET' if payload is None else 'POST', path,
                body=None if payload is None else json.dumps(payload),
                headers={'Authorization':'Bearer fixture-management', 'Content-Type':'application/json'})
            response = connection.getresponse(); body = response.read()
            assert response.status == 200, (path, response.status, body)
            return json.loads(body)
        finally: connection.close()
    try:
        deadline = time.monotonic() + 8
        while True:
            assert child.poll() is None, b''.join(output)
            try: request('/healthz'); break
            except (OSError, http.client.HTTPException):
                assert time.monotonic() < deadline, 'management server not ready'
        started = request('/v8/management/oauth/auth-url', {'provider':'devin','proxy_url':proxy_url})
        state = started['state']
        auth = urllib.parse.parse_qs(urllib.parse.urlsplit(started['url']).query)
        assert auth['redirect_uri'] == [f'http://127.0.0.1:{port}/callback'], auth
        request('/v0/management/oauth-callback?' + urllib.parse.urlencode({'state':state,'code':'fixture-code'}))
        while True:
            observed = request('/v0/management/get-auth-status?state=' + state)
            if observed['status'] != 'wait': break
            assert time.monotonic() < deadline, observed
        assert observed['status'] == 'ok', (observed, [path for _, path, _ in fixture['requests']], list(errors.queue))
        value = json.loads((folder / 'auth/devin-profile-user.json').read_text())
        assert_enriched(value)
        assert [path for _, path, _ in fixture['requests']] == ['/auth/cli/token', '/v3/self', status_path]
        child.send_signal(signal.SIGTERM)
        finish(child, reader, output)
    finally:
        if child.poll() is None: child.kill(); child.wait()
finally:
    proxy.shutdown(); proxy.server_close()
"#;
