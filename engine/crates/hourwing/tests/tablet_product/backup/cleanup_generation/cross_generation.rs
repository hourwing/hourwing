// SPDX-License-Identifier: Apache-2.0
//! Cross-generation checks on the same exports, CLI and running nodes as the stale cleanup retry.

use super::*;

fn assert_rejected(cmd: &mut Command, reason: &str) {
    let out = cmd.output().unwrap();
    assert_eq!(out.status.code(), Some(1), "{cmd:?}: {out:?}");
    assert!(out.stdout.is_empty(), "{cmd:?}: {out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stderr).trim(),
        format!("online: {reason}"),
        "{cmd:?}"
    );
}

pub(super) fn reject_wrong_owner(cmd: &mut Command, node_id: u64, destination: &Path) {
    // The valid retry uses this exact destination. Include dangling links and leftover stages.
    let entries = || {
        fs::read_dir(destination.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<BTreeSet<_>>()
    };
    let before = entries();
    assert!(!before.contains(destination.file_name().unwrap()));
    let reason = format!("owner.json mismatch on node-{node_id}");
    assert_rejected(cmd, &reason);
    assert_eq!(
        entries(),
        before,
        "unexpected publication at {destination:?}"
    );
    eprintln!("refused {destination:?} with {reason}");
}

pub(super) fn with_one_old_export(
    cut_b: &ExportedCut,
    cut_a: &ExportedCut,
    node_id: u64,
) -> ExportedCut {
    let mut exports = cut_b.exports.clone();
    let slot = exports.iter().position(|(id, _)| *id == node_id).unwrap();
    let old = cut_a.exports.iter().find(|(id, _)| *id == node_id).unwrap();
    assert_ne!(exports[slot].1, old.1);
    exports[slot].clone_from(old);
    ExportedCut {
        url: cut_b.url.clone(),
        receipt: cut_b.receipt.clone(),
        receipt_sha256: cut_b.receipt_sha256.clone(),
        exports,
    }
}

// Observe the real online.py process without intercepting or replacing its transport. The
// positive B cleanup exercises the same hook. The events cover this CLI's urllib/socket path.
// Whether the server received packets can only be inferred from this client-side observation.
fn audited_cleanup(cleanup: &Command, log: &Path) -> Command {
    const OBSERVE: &str = r#"
import runpy, sys
with open(sys.argv.pop(1), "x") as events:
    def observe(event, args):
        if event == "urllib.Request":
            print(args[3], args[0], file=events)
        elif event == "socket.connect":
            print(event, file=events)
    sys.addaudithook(observe)
    runpy.run_path(sys.argv.pop(1), run_name="__main__")
"#;
    let mut args = cleanup.get_args();
    assert_eq!(args.next(), Some(std::ffi::OsStr::new("-B")));
    let mut cmd = Command::new(cleanup.get_program());
    cmd.args(["-B", "-c", OBSERVE]).arg(log).args(args);
    cmd
}

pub(super) fn reject_cleanup(cleanup: &Command, evidence: &Path) {
    let log = evidence.join("cleanup-a-with-b-bundle.events");
    let reason = "bundle cut-receipt.json does not match --receipt / --receipt-sha256";
    assert_rejected(&mut audited_cleanup(cleanup, &log), reason);
    assert_eq!(
        fs::read_to_string(log).unwrap(),
        "",
        "unexpected network activity"
    );
    eprintln!("refused cleanup with {reason} before any urllib request or socket connection");
}

pub(super) fn cleanup_with_request(cleanup: &Command, url: &str, evidence: &Path) -> String {
    let log = evidence.join("cleanup-b.events");
    let stdout = checked_output(&mut audited_cleanup(cleanup, &log));
    let events = fs::read_to_string(log).unwrap();
    let post = format!("POST {url}/api/v1/cluster/backup/v2/cleanup");
    assert!(events.lines().any(|line| line == post), "{events}");
    assert!(
        events.lines().any(|line| line == "socket.connect"),
        "{events}"
    );
    eprintln!("observed B cleanup request and connection\n{events}");
    stdout
}
