use crate::{config::Config, run_command};
use std::{collections::BTreeSet, fs, path::Path, process::Command};

// A build-script crate name is always build_script_main, not the library identity.
pub const PREFIX: &str = "oxy_btls_0_5_6";

#[derive(Debug)]
pub struct PrefixCallback { pub symbols: BTreeSet<String>, pub apple: bool }
impl bindgen::callbacks::ParseCallbacks for PrefixCallback {
    fn generated_link_name_override(&self, item: bindgen::callbacks::ItemInfo<'_>) -> Option<String> {
        self.symbols.contains(item.name).then(|| format!("{}{PREFIX}_{}", if self.apple { "_" } else { "" }, item.name))
    }
}

// Prefix at compilation, including assembly and internal references; objcopy cannot
// safely rename Mach-O archives and must not accidentally rename libc imports.
pub fn prefix_symbols(config: &Config, build_dir: &Path) {
    let header_dir = config.out_dir.join("prefix_include");
    fs::create_dir_all(&header_dir).unwrap();
    let mut command = Command::new(std::env::var_os("NM").unwrap_or_else(|| "nm".into()));
    command.arg("-g");
    for name in ["ssl", "crypto"] {
        let archive = [build_dir.join(format!("lib{name}.a")), build_dir.join(name).join(format!("lib{name}.a")), build_dir.join("Debug").join(format!("{name}.lib")), build_dir.join("Release").join(format!("{name}.lib"))].into_iter().find(|p| p.exists()).expect("BoringSSL archive missing");
        command.arg(archive);
    }
    let output = run_command(&mut command).unwrap();
    let apple = matches!(config.target_os.as_str(), "macos" | "ios");
    let symbols: BTreeSet<String> = String::from_utf8(output.stdout).unwrap().lines().filter_map(|line| {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() != 3 || !matches!(fields[1], "T" | "D" | "B" | "C" | "R" | "W" | "S") { return None; }
        let name = if apple { fields[2].strip_prefix('_')? } else { fields[2] };
        if name.starts_with(PREFIX) || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') { return None; }
        Some(name.to_owned())
    }).collect();
    assert!(symbols.contains("SSL_new") && symbols.contains("ERR_get_error"), "incomplete BoringSSL symbol table");
    fs::write(header_dir.join("symbols.txt"), symbols.iter().cloned().collect::<Vec<_>>().join("\n")).unwrap();
    let mut c = String::new();
    let mut asm = String::from("#if !defined(__APPLE__)\n#include <boringssl_prefix_symbols.h>\n#else\n");
    let mut nasm = String::from("%ifidn __OUTPUT_FORMAT__, win32\n");
    for name in &symbols {
        c.push_str(&format!("#define {name} {PREFIX}_{name}\n"));
        asm.push_str(&format!("#define _{name} _{PREFIX}_{name}\n"));
        nasm.push_str(&format!("%xdefine _{name} _{PREFIX}_{name}\n"));
    }
    asm.push_str("#endif\n");
    nasm.push_str("%else\n");
    for name in &symbols { nasm.push_str(&format!("%xdefine {name} {PREFIX}_{name}\n")); }
    nasm.push_str("%endif\n");
    fs::write(header_dir.join("boringssl_prefix_symbols.h"), c).unwrap();
    fs::write(header_dir.join("boringssl_prefix_symbols_asm.h"), asm).unwrap();
    fs::write(header_dir.join("boringssl_prefix_symbols_nasm.inc"), nasm).unwrap();
}
