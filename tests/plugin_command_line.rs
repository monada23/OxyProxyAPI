use oxyproxy_api::{
    plugin::{NativePlugin, adapters::PluginAdapter},
    runtime::{
        backends::{
            Authority,
            git::{GitConfig, GitStore},
        },
        cli::{CliOptions, FlagKind, FlagSpec, usage},
        command_line::{CommandLine, HostConfigSummary},
        credentials::Credentials,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

type Calls = Arc<Mutex<Vec<(String, String, Value)>>>;

async fn native(directory: &Path, role: u8, calls: Calls) -> Arc<PluginAdapter> {
    let path = directory.join(format!("cli-{role}.{}", std::env::consts::DLL_EXTENSION));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(format!("-DROLE={role}"))
        .arg("tests/fixtures/compat/plugin_command_line/native.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let plugin = NativePlugin::load(
        format!("cli-{role}"),
        &path,
        Arc::new(move |context, method, bytes| {
            calls.lock().unwrap().push((
                context.plugin_id.to_string(),
                method.into(),
                serde_json::from_slice(bytes).unwrap(),
            ));
            Ok(br#"{"ok":true,"result":null}"#.to_vec())
        }),
    )
    .unwrap();
    PluginAdapter::register(plugin, CancellationToken::new(), b"{}")
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_commands_register_by_priority_execute_all_and_persist_selected_authority() {
    let directory = tempfile::tempdir().unwrap();
    let calls: Calls = Default::default();
    let mut plugins = Vec::new();
    for role in [0, 4, 1, 2, 3] {
        plugins.push(native(directory.path(), role, calls.clone()).await);
    }
    let cli = CommandLine::register(plugins.clone(), CancellationToken::new()).await;
    assert_eq!(cli.flag_specs().len(), 9);
    assert_eq!(cli.flag_specs()["shared"].kind, FlagKind::Bool);
    let defaults = CliOptions::parse(Vec::new(), cli.flag_specs()).unwrap();
    assert_eq!(defaults.string("large"), "9223372036854775807");
    assert_eq!(defaults.string("elapsed"), "1m30s");
    assert_eq!(defaults.string("integer"), "3");
    assert!(!cli.has_triggered(&defaults));
    let args: Vec<_> = [
        "--shared=false",
        "-config",
        "resolved.yaml",
        "--large=-9223372036854775808",
        "-ratio=1000000",
        "--elapsed=1m30.000000001s",
        "-integer=+0007",
        "-low-command",
        "--last-command",
        "positional",
        "-not-parsed",
    ]
    .map(str::to_owned)
    .into();
    let options = CliOptions::parse(args.clone(), cli.flag_specs()).unwrap();
    assert!(cli.has_triggered(&options));
    assert!(options.is_set("shared"));
    assert!(options.is_set("config"));
    assert!(!options.boolean("shared"));
    assert_eq!(options.positional, ["positional", "-not-parsed"]);
    let help = usage("oxyproxy-api", cli.flag_specs());
    let oracle: Value = serde_json::from_slice(
        &std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/compat/plugin_command_line/help.json"
        ))
        .expect("generate the pinned Go help fixture with TestOxyCLIUsageExport"),
    )
    .unwrap();
    assert_eq!(usage("oxyproxy-api", &BTreeMap::new()), oracle["builtins"]);
    assert_eq!(help, oracle["plugins"]);
    assert!(help.contains("  -elapsed value\n     (default 1m30s)\n"));
    assert!(help.contains("  -shared mode\n    High priority mode command\n"));
    assert!(help.contains("  -description text\n    Describe text using `style` (default unchanged)\n"));
    assert!(help.contains("  -x\tShort command (default true)\n"));
    let remote_path = directory.path().join("authority.git");
    let remote = git2::Repository::init_bare(&remote_path).unwrap();
    let git = GitStore::open(GitConfig {
        url: remote_path.to_string_lossy().into(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path: directory.path().join("selected-authority"),
    })
    .unwrap();
    let auth_dir = git.mirror.auth_dir.clone();
    let authority = Arc::new(Authority::Git(git));
    let credentials = Credentials::open_with_authority(authority.clone()).unwrap();
    let host = HostConfigSummary {
        auth_dir: auth_dir.to_string_lossy().into(),
        proxy_url: "socks5h://localhost:1080".into(),
        force_model_prefix: true,
        oauth_model_alias: Some(BTreeMap::new()),
        excluded_models: None,
    };
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let result = cli
        .execute(
            &options,
            "/bin/oxyproxy-api",
            &args,
            "/resolved/config.yaml",
            &host,
            Some(&credentials),
            CancellationToken::new(),
            &mut stdout,
            &mut stderr,
        )
        .await;
    assert!(result.handled);
    assert_eq!(result.exit_code, 7);
    let mut expected = b"high\0out\n".to_vec();
    expected.extend_from_slice(
        format!(
            "Authentication saved to {}\nlow-out\nlast-out\n",
            auth_dir.join("saved.json").display()
        )
        .as_bytes(),
    );
    assert_eq!(stdout, expected);
    assert_eq!(stderr, b"high-err\nlow-err\nlast-err\n");
    let persisted: Value =
        serde_json::from_slice(&std::fs::read(auth_dir.join("saved.json")).unwrap()).unwrap();
    assert_eq!(
        persisted,
        json!({"type":"claude","disabled":false,"access_token":"plugin-token","email":"metadata@example.test","base_url":"https://example.test","unknown":{"keep":true},"oauth_provider":"portal"})
    );
    let tree = remote
        .find_reference("refs/heads/main")
        .unwrap()
        .peel_to_commit()
        .unwrap()
        .tree()
        .unwrap();
    let blob = remote
        .find_blob(tree.get_path(Path::new("auths/saved.json")).unwrap().id())
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(blob.content()).unwrap(),
        persisted
    );
    drop(credentials);
    let reopened = Credentials::open_with_authority(authority).unwrap();
    assert_eq!(reopened.snapshot()[0].provider.as_ref(), "claude");
    assert_eq!(
        reopened.snapshot()[0].metadata["access_token"],
        "plugin-token"
    );
    let recorded = calls.lock().unwrap();
    assert_eq!(
        recorded
            .iter()
            .map(|(id, method, _)| (id.as_str(), method.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("cli-4", "command_line.register"),
            ("cli-1", "command_line.register"),
            ("cli-2", "command_line.register"),
            ("cli-3", "command_line.register"),
            ("cli-1", "command_line.execute"),
            ("cli-2", "command_line.execute"),
            ("cli-3", "command_line.execute")
        ]
    );
    let request = &recorded[4].2;
    assert_eq!(request["Program"], "/bin/oxyproxy-api");
    assert_eq!(request["Args"], json!(args));
    assert_eq!(request["ConfigPath"], "/resolved/config.yaml");
    assert_eq!(request["Host"]["AuthDir"], host.auth_dir);
    assert_eq!(request["Host"]["ProxyURL"], host.proxy_url);
    assert_eq!(request["Host"]["OAuthModelAlias"], json!({}));
    assert_eq!(request["Plugin"], json!({"Name":"cli-fixture"}));
    for (name, kind, value, explicit) in [
        ("shared", "bool", "false", true),
        ("large", "int64", "-9223372036854775808", true),
        ("integer", "int", "7", true),
        ("ratio", "float64", "1e+06", true),
        ("elapsed", "duration", "1m30.000000001s", true),
        ("description", "string", "unchanged", false),
        ("x", "bool", "true", false),
        ("config", "", "resolved.yaml", false),
        ("discover-include", "", "", false),
    ] {
        assert_eq!(
            request["Flags"][name],
            json!({"Name":name,"Type":kind,"Value":value,"Set":explicit})
        );
    }
    assert_eq!(request["TriggeredFlags"].as_object().unwrap().len(), 5);
    assert_eq!(
        recorded[5].2["TriggeredFlags"],
        json!({"low-command":{"Name":"low-command","Type":"bool","Value":"true","Set":true}})
    );
    drop(recorded);
    for plugin in plugins {
        plugin.native.shutdown();
    }
}

#[test]
fn go_typed_values_and_separate_discover_flagset() {
    let specs = BTreeMap::from([
        (
            "duration".into(),
            FlagSpec {
                kind: FlagKind::Duration,
                default: "0s".into(),
                help: String::new(),
            },
        ),
        (
            "float".into(),
            FlagSpec {
                kind: FlagKind::Float64,
                default: "0".into(),
                help: String::new(),
            },
        ),
        (
            "int64".into(),
            FlagSpec {
                kind: FlagKind::Int64,
                default: "0".into(),
                help: String::new(),
            },
        ),
    ]);
    let help = usage("oxyproxy-api", &specs);
    assert!(help.contains("  -duration value\n     (default 0s)\n"));
    assert!(help.contains("  -float value\n    \n"));
    assert!(help.contains("  -int64 value\n    \n"));
    for (raw, expected) in [
        (".5h", "30m0s"),
        ("1001us", "1.001ms"),
        ("0.000000001s", "1ns"),
        ("-9223372036854775808ns", "-2562047h47m16.854775808s"),
        ("9223372036854775807ns", "2562047h47m16.854775807s"),
        ("+0", "0s"),
        ("1μs", "1µs"),
    ] {
        let options = CliOptions::parse([format!("-duration={raw}")], &specs).unwrap();
        assert_eq!(options.string("duration"), expected);
    }
    for (raw, expected) in [
        ("0x1.fp+2", "7.75"),
        ("0x_1p0", "1"),
        ("0x1p-1074", "5e-324"),
        ("0x1.00000000000008p0", "1"),
        ("0x1.0000000000000800001p0", "1.0000000000000002"),
        ("1_000_000", "1e+06"),
        ("0.00001", "1e-05"),
        ("+Inf", "+Inf"),
        ("NaN", "NaN"),
        ("-0.0", "-0"),
    ] {
        let options = CliOptions::parse([format!("-float={raw}")], &specs).unwrap();
        assert_eq!(options.string("float"), expected);
    }
    let options = CliOptions::parse(
        [
            "discover",
            "--json",
            "-timeout=5",
            "--include=en0,en1",
            "--include=en0",
            "--config=scan.yaml",
            "--",
            "-not-a-flag",
        ]
        .map(str::to_owned),
        &specs,
    )
    .unwrap();
    assert!(options.discover_subcommand && options.boolean("json"));
    assert_eq!(options.integer("timeout"), 5);
    assert_eq!(options.interface_list("include"), ["en0", "en1"]);
    assert_eq!(options.string("config"), "scan.yaml");
    assert!(!options.flags.contains_key("tui"));
    assert!(!options.flags.contains_key("duration"));
    assert_eq!(options.positional, ["-not-a-flag"]);
    let bool_positional =
        CliOptions::parse(["-tui", "false", "-standalone"].map(str::to_owned), &specs).unwrap();
    assert!(bool_positional.boolean("tui"));
    assert_eq!(bool_positional.positional, ["false", "-standalone"]);
}
