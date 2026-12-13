// SPDX-License-Identifier: Apache-2.0
#![cfg(all(any(target_os = "linux", target_os = "macos"), feature = "jemalloc"))]

use std::process::Command;

fn settings(extra: &str) -> String {
    let child = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .env(
            "_RJEM_MALLOC_CONF",
            format!("stats_print:true,stats_print_opts:abxld{extra}"),
        )
        .arg("--version")
        .output()
        .unwrap();
    assert!(child.status.success());
    let stderr = String::from_utf8(child.stderr).unwrap();
    assert!(!stderr.contains("Invalid conf pair"), "{stderr}");
    stderr
}

#[test]
fn server_loads_the_linked_defaults_before_main_and_accepts_process_overrides() {
    let defaults = settings("");
    assert!(
        defaults.contains("Global variable malloc_conf: \"narenas_ratio:0.25,"),
        "{defaults}"
    );
    assert!(defaults.contains("opt.dirty_decay_ms: 800 "), "{defaults}");
    assert!(defaults.contains("opt.muzzy_decay_ms: 0 "), "{defaults}");
    let overridden = settings(",narenas:2,dirty_decay_ms:1633");
    assert!(
        overridden
            .lines()
            .any(|line| line.trim() == "opt.narenas: 2"),
        "{overridden}"
    );
    assert!(
        overridden.contains("opt.dirty_decay_ms: 1633 "),
        "{overridden}"
    );
}
