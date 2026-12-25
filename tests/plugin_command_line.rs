use oxyproxy_api::{
    plugin::{NativePlugin, adapters::PluginAdapter},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::{
            Authority, BackendConfig,
            git::{GitConfig, GitStore},
        },
        cli::{CliOptions, FlagKind, FlagSpec, usage},
        command_line::{CommandLine, HostConfigSummary},
        credentials::Credentials,
        process::bootstrap::BootstrapPlugins,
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

fn compile_native(directory: &Path, role: u8, lifecycle: bool) -> std::path::PathBuf {
    let path = directory.join(format!("cli-{role}.{}", std::env::consts::DLL_EXTENSION));
    let mut command = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()));
    if lifecycle {
        command.arg("-DLIFECYCLE");
    }
    let output = command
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
    path
}

async fn native(directory: &Path, role: u8, calls: Calls) -> Arc<PluginAdapter> {
    let path = compile_native(directory, role, false);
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
    let mut cli = CommandLine::register(&plugins, CancellationToken::new()).await;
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
    assert!(
        help.contains("  -description text\n    Describe text using `style` (default unchanged)\n")
    );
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
        oauth_model_alias: serde_json::from_value(json!({
            "claude": [{"name": "native-model", "alias": "public-model"}]
        }))
        .unwrap(),
        excluded_models: None,
    };
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let result = cli
        .execute(
            &plugins,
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
    assert_eq!(
        request["Host"]["OAuthModelAlias"],
        json!({"claude": [{"Name": "native-model", "Alias": "public-model"}]})
    );
    assert_eq!(
        request["Plugin"],
        json!({"Name":"cli-fixture","Version":"1","Author":"fixture","GitHubRepository":"https://example.invalid/fixture","Logo":"","ConfigFields":null})
    );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_snapshot_controls_dispatch_order_and_flag_hits() {
    let directory = tempfile::tempdir().unwrap();
    let calls: Calls = Default::default();
    let mut plugins = Vec::new();
    for role in [1, 2, 3] {
        plugins.push(native(directory.path(), role, calls.clone()).await);
    }
    let mut cli = CommandLine::register(&plugins, CancellationToken::new()).await;
    let args: Vec<_> = ["-shared", "-low-command", "-last-command"]
        .map(str::to_owned)
        .into();
    let options = CliOptions::parse(args.clone(), cli.flag_specs()).unwrap();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let result = cli
        .execute(
            &[plugins[2].clone(), plugins[1].clone()],
            &options,
            "oxyproxy-api",
            &args,
            "config.yaml",
            &HostConfigSummary::default(),
            None,
            CancellationToken::new(),
            &mut stdout,
            &mut stderr,
        )
        .await;
    assert!(result.handled);
    assert_eq!(result.exit_code, 9);
    assert_eq!(stdout, b"last-out\nlow-out\n");
    assert_eq!(stderr, b"last-err\nlow-err\n");
    assert!(cli.has_triggered(&options));
    let recorded = calls.lock().unwrap();
    assert_eq!(
        recorded
            .iter()
            .map(|(id, method, _)| (id.as_str(), method.as_str()))
            .collect::<Vec<_>>(),
        [
            ("cli-1", "command_line.register"),
            ("cli-2", "command_line.register"),
            ("cli-3", "command_line.register"),
            ("cli-3", "command_line.execute"),
            ("cli-2", "command_line.execute"),
        ]
    );
    assert_eq!(
        recorded[3].2["Flags"]["shared"],
        json!({"Name":"shared","Type":"","Value":"true","Set":false})
    );
    assert_eq!(
        recorded[3].2["TriggeredFlags"],
        json!({"last-command":{"Name":"last-command","Type":"bool","Value":"true","Set":true}})
    );
    drop(recorded);
    for plugin in plugins {
        plugin.native.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_reconfigure_keeps_accepted_cli_state_and_replacement_detaches_flags() {
    for mode in ["accepted", "priority", "reject", "recover", "path", "image"] {
        let directory = tempfile::tempdir().unwrap();
        let plugins = directory.path().join("plugins");
        std::fs::create_dir(&plugins).unwrap();
        let first_path = compile_native(&plugins, 1, true);
        compile_native(&plugins, 2, true);
        let config_path = directory.path().join("config.yaml");
        let auth_dir = directory.path().join("auth");
        let mut config = json!({
            "port":8317, "auth-dir":auth_dir, "plugins":{"enabled":true,"dir":plugins,
                "configs":{"cli-1":{"enabled":true,"priority":20},"cli-2":{"enabled":true,"priority":10}}}
        });
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let bootstrap = BootstrapPlugins::load(&config_path, &CancellationToken::new()).await;
        let initial = bootstrap.adapters();
        let original_instance = initial[0].native.instance_id();
        let mut cli = CommandLine::register(&initial, CancellationToken::new()).await;
        let args: Vec<_> = ["-shared", "-low-command"].map(str::to_owned).into();
        let options = CliOptions::parse(args.clone(), cli.flag_specs()).unwrap();
        config["plugins"]["configs"]["cli-2"]["priority"] = json!(30);
        config["plugins"]["configs"]["cli-1"]["priority"] = json!(match mode {
            "reject" | "recover" => 100,
            "priority" => 40,
            _ => 0,
        });
        if mode != "priority" {
            config["plugins"]["configs"]["cli-1"]["mode"] = json!(mode);
        }
        if mode == "path" {
            let replacement = directory.path().join("replacement");
            std::fs::create_dir(&replacement).unwrap();
            std::fs::copy(
                &first_path,
                replacement.join(first_path.file_name().unwrap()),
            )
            .unwrap();
            let second_path = plugins.join(format!("cli-2.{}", std::env::consts::DLL_EXTENSION));
            std::fs::copy(
                &second_path,
                replacement.join(second_path.file_name().unwrap()),
            )
            .unwrap();
            config["plugins"]["dir"] = json!(replacement);
        } else if mode == "image" {
            let replacement = directory.path().join("replacement");
            std::fs::create_dir(&replacement).unwrap();
            let image = compile_native(&replacement, 3, true);
            std::fs::copy(image, &first_path).unwrap();
        }
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let app = Application::open(
            oxyproxy_api::config::Config::parse_yaml(&serde_json::to_vec(&config).unwrap())
                .unwrap(),
            BackendConfig::Local {
                auth_dir: auth_dir.clone(),
                config_path,
            },
            ApplicationOptions {
                bootstrap_plugins: Some(bootstrap.clone()),
                local_model: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        bootstrap.close();
        let accepted = app.plugins.read().unwrap().clone();
        let first = accepted
            .iter()
            .find(|plugin| plugin.native.id() == "cli-1")
            .unwrap();
        assert_eq!(
            first.native.instance_id() == original_instance,
            !matches!(mode, "path" | "image"),
            "{mode}"
        );
        assert_eq!(
            first.registration.metadata["Name"],
            if mode == "accepted" {
                "cli-updated"
            } else {
                "cli-fixture"
            },
            "{mode}"
        );
        if !matches!(mode, "path" | "image") {
            assert_eq!(
                accepted[0].native.id(),
                if mode == "priority" { "cli-1" } else { "cli-2" },
                "{mode}"
            );
        }
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let result = cli
            .execute(
                &accepted,
                &options,
                "oxyproxy-api",
                &args,
                "config.yaml",
                &HostConfigSummary::default(),
                app.credentials.as_deref(),
                CancellationToken::new(),
                &mut stdout,
                &mut stderr,
            )
            .await;
        if mode == "path" {
            assert!(!result.handled);
            assert_eq!(result.exit_code, 0);
            assert!(stdout.is_empty());
            assert!(stderr.is_empty());
            assert!(!cli.has_triggered(&options));
        } else {
            assert!(result.handled, "{mode}");
            assert_eq!(
                result.exit_code,
                7,
                "{mode}: {}",
                String::from_utf8_lossy(&stderr)
            );
            assert!(
                stdout.starts_with(if mode == "priority" {
                    b"high\0out"
                } else {
                    b"low-out\n"
                }),
                "{mode}: {stdout:?}"
            );
            assert_eq!(
                stderr,
                if mode == "image" {
                    b"low-err\n".as_slice()
                } else if mode == "priority" {
                    b"high-err\nlow-err\n".as_slice()
                } else {
                    b"low-err\nhigh-err\n".as_slice()
                },
                "{mode}"
            );
            if mode != "image" {
                let saved: Value =
                    serde_json::from_slice(&std::fs::read(auth_dir.join("saved.json")).unwrap())
                        .unwrap();
                assert_eq!(saved["access_token"], "plugin-token", "{mode}");
            }
        }
        app.shutdown().await.unwrap();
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
