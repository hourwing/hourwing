//! Hourwing server.
//!
//! ```text
//! hourwing --tablet-cluster-dir DIR --tablet-config FILE --tablet-node ID --peer-tls-dir DIR [--role all|storage] [--tablet-bootstrap]
//! hourwing --role gateway --tablet-config FILE --peer-tls-dir DIR
//! hourwing --tablet-cluster-dir DIR [--tablet-nodes N] [--tablet-count M]
//! hourwing status [--url URL] [--json] [--bearer-token-file PATH]
//! hourwing drain --node ID [--url URL] [--wait] [--timeout SECS] [--bearer-token-file PATH]
//! hourwing undrain --node ID [--url URL] [--bearer-token-file PATH]
//! hourwing remove --node ID [--url URL] [--bearer-token-file PATH]
//! hourwing relocate-voter --from OLD_ID --to NEW_ID [--url URL] [--bearer-token-file PATH]
//! hourwing cert --out DIR [--nodes N]
//! hourwing cert --out DIR --revoke node-N|gateway|CERT_FILE
//! hourwing backup-inspect --node-dir DIR
//! hourwing offline-raft-check [--summary]
//! hourwing --version
//! ```
//!
//! The first form runs one storage node of a cluster, the second a stateless query and write
//! gateway, and the third a single-process development cluster whose nodes share one data
//! directory. `cert` creates the cluster CA and the mutual TLS identities that nodes and gateways
//! use for peer RPC; `cert --revoke` adds a certificate to the CA's revocation list, which
//! running processes reread from `crl.pem` in their identity directory. `--version` prints the
//! release with the peer protocol versions it speaks
//! and the cluster versions it runs. Common options: `--retention-period DUR`, `--self-monitoring`,
//! `--self-monitoring-interval DUR`, `--listen ADDR`, `--allow-anonymous`, `--threads N`,
//! `--memory-percent N`, `--memory-budget-mib N`, `--label-cache-mib N`,
//! `--log-format text|json`, `--log-level FILTER`.
//! Without strict authentication in the manifest, `--listen` must be a loopback address unless
//! `--allow-anonymous` is given.
//!
//! Servers log to stderr through `tracing`, including the embedded OpenRaft: text lines by
//! default, or JSON lines with `--log-format json` (`HOURWING_LOG_FORMAT`). `--log-level`
//! (`HOURWING_LOG`) takes a default level and `target=level` pairs, such as `info,openraft=warn`.
//!
//! A storage node listens for peer RPC on its manifest address, or on `--peer-listen ADDR`, such
//! as `0.0.0.0:9301` in a Kubernetes pod that peers reach by its DNS name.
//!
//! A manifest with one peer runs single-node mode: node 1 keeps the only replica of every tablet,
//! acknowledges a write after one local `fdatasync`, and can never join or become a cluster
//! (`cert --nodes 1` issues its identities). `hourwing start --single-node` sets it up in one
//! directory and runs it in this process.

mod allocator;
mod host;
mod single;
mod status_cli;

use hourwing_cluster::product::{GatewayNode, ProductNode, ProductOpenOptions};
use hourwing_cluster::runtime::{ClusterRuntime, ClusterRuntimeConfig};
use hourwing_cluster::NodeRole;
use std::path::PathBuf;
use std::process::ExitCode;

fn usage() -> ! {
    eprintln!("usage: hourwing --tablet-cluster-dir DIR --tablet-config FILE --tablet-node ID --peer-tls-dir DIR [--role all|storage] [--tablet-bootstrap] [--peer-listen ADDR] [--retention-period DUR] [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--allow-anonymous] [--threads N]");
    eprintln!("       hourwing --role gateway --tablet-config FILE --peer-tls-dir DIR [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--allow-anonymous] [--threads N]");
    eprintln!(
        "       hourwing --tablet-cluster-dir DIR [--tablet-nodes N] [--tablet-count M] [--retention-period DUR] [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--allow-anonymous] [--threads N]"
    );
    eprintln!(
        "       hourwing status [--url http://127.0.0.1:9201] [--json] [--bearer-token-file PATH]"
    );
    eprintln!(
        "       hourwing drain --node ID [--url http://127.0.0.1:9201] [--wait] [--timeout SECS] [--bearer-token-file PATH]"
    );
    eprintln!(
        "       hourwing undrain --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]"
    );
    eprintln!(
        "       hourwing remove --node ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]"
    );
    eprintln!(
        "       hourwing relocate-voter --from OLD_ID --to NEW_ID [--url http://127.0.0.1:9201] [--bearer-token-file PATH]"
    );
    eprintln!("       hourwing cert --out DIR [--nodes N]");
    eprintln!("       hourwing cert --out DIR --revoke node-N|gateway|CERT_FILE");
    eprintln!("       hourwing backup-inspect --node-dir DIR");
    eprintln!("       hourwing offline-raft-check [--summary]  (current node directory)");
    eprintln!("       hourwing --version");
    eprintln!("{}", host::USAGE);
    eprintln!("{}", single::USAGE);
    eprintln!("Server memory targets: [--memory-percent 1..90] [--memory-budget-mib N] [--label-cache-mib N]");
    eprintln!(
        "Server logs: [--log-format text|json] [--log-level FILTER, e.g. info,openraft=warn]"
    );
    std::process::exit(2);
}

fn main() -> ExitCode {
    let mut tablet_cluster_dir: Option<PathBuf> = None;
    let mut tablet_nodes: Option<usize> = None;
    let mut tablet_count: Option<u16> = None;
    let mut tablet_config: Option<PathBuf> = None;
    let mut tablet_node: Option<u64> = None;
    let mut peer_tls_dir: Option<PathBuf> = None;
    let mut peer_listen: Option<std::net::SocketAddr> = None;
    let mut tablet_bootstrap = false;
    let mut retention_period: Option<String> = None;
    let mut memory_percent = 60;
    let mut memory_limit_mib = None;
    let mut label_cache_mib = None;
    let mut role_arg: Option<String> = None;
    let mut self_monitoring = false;
    let mut self_monitoring_interval: Option<String> = None;
    let mut listen = "127.0.0.1:9201".to_string();
    let mut allow_anonymous = false;
    let mut log_format: Option<String> = None;
    let mut log_level: Option<String> = None;
    let mut threads: usize = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().is_some_and(|arg| arg == "offline-raft-check") {
        args.next();
        return offline_raft_check(args);
    }
    if args
        .peek()
        .is_some_and(|arg| matches!(arg.as_str(), "start" | "join"))
    {
        let args: Vec<String> = args.collect();
        let result = if args[0] == "start" && args.iter().any(|arg| arg == "--single-node") {
            single::run(args.into_iter().skip(1))
        } else {
            host::run(args.into_iter())
        };
        return match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("hourwing: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args.peek().is_some_and(|arg| arg == "--supervised") {
        args.next();
        std::thread::spawn(|| {
            use std::io::Read;
            let _ = std::io::stdin().read(&mut [0]);
            hourwing_cluster::http_server::stop_supervised_server();
        });
    }
    if args.peek().is_some_and(|arg| arg == "status") {
        args.next();
        return match status_cli::run(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("hourwing: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args
        .peek()
        .is_some_and(|arg| matches!(arg.as_str(), "drain" | "undrain"))
    {
        let draining = args.next().as_deref() == Some("drain");
        return match status_cli::run_drain(args, draining) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("hourwing: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args.peek().is_some_and(|arg| arg == "remove") {
        args.next();
        return match status_cli::run_remove(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("hourwing: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args.peek().is_some_and(|arg| arg == "relocate-voter") {
        args.next();
        return match status_cli::run_relocate_voter(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("hourwing: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args.peek().is_some_and(|arg| arg == "cert") {
        args.next();
        return cert(args);
    }
    if args.peek().is_some_and(|arg| arg == "backup-inspect") {
        args.next();
        return backup_inspect_cli(args);
    }
    while let Some(a) = args.next() {
        let (k, v) = match a.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (a.clone(), None),
        };
        let mut val = || v.clone().or_else(|| args.next()).unwrap_or_else(|| usage());
        match k.as_str() {
            "--tablet-cluster-dir" => tablet_cluster_dir = Some(PathBuf::from(val())),
            "--tablet-config" => tablet_config = Some(PathBuf::from(val())),
            "--tablet-node" => tablet_node = Some(val().parse().unwrap_or_else(|_| usage())),
            "--peer-tls-dir" => peer_tls_dir = Some(PathBuf::from(val())),
            "--peer-listen" => peer_listen = Some(val().parse().unwrap_or_else(|_| usage())),
            "--tablet-bootstrap" if v.is_none() => tablet_bootstrap = true,
            "--retention-period" => retention_period = Some(val()),
            "--memory-percent" => memory_percent = val().parse().unwrap_or_else(|_| usage()),
            "--memory-budget-mib" => {
                memory_limit_mib = Some(val().parse().unwrap_or_else(|_| usage()))
            }
            "--label-cache-mib" => {
                label_cache_mib = Some(val().parse().unwrap_or_else(|_| usage()))
            }
            "--self-monitoring" if v.is_none() => self_monitoring = true,
            "--self-monitoring-interval" => self_monitoring_interval = Some(val()),
            "--tablet-nodes" => tablet_nodes = Some(val().parse().unwrap_or_else(|_| usage())),
            "--tablet-count" => tablet_count = Some(val().parse().unwrap_or_else(|_| usage())),
            "--listen" => listen = val(),
            "--allow-anonymous" if v.is_none() => allow_anonymous = true,
            "--log-format" => log_format = Some(val()),
            "--log-level" => log_level = Some(val()),
            "--threads" => threads = val().parse().unwrap_or_else(|_| usage()),
            "--role" => role_arg = Some(val()),
            "--data-dir" => {
                eprintln!(
                    "hourwing: --data-dir started the removed single-node engine; use hourwing start --single-node --dir DIR for one storage process that keeps one replica, or --tablet-cluster-dir DIR for a single-process development cluster"
                );
                return ExitCode::from(2);
            }
            "-V" | "--version" if v.is_none() => {
                println!(
                    "hourwing {} (peer protocol {}, cluster versions {})",
                    hourwing_cluster::version::RELEASE,
                    hourwing_cluster::version::peer_protocol(),
                    hourwing_cluster::version::cluster_versions()
                );
                return ExitCode::SUCCESS;
            }
            "-h" | "--help" => usage(),
            _ => {
                eprintln!("unknown argument {a}");
                usage()
            }
        }
    }
    if let Err(error) = hourwing_cluster::logging::init(log_format.as_deref(), log_level.as_deref())
    {
        eprintln!("hourwing: {error}");
        return ExitCode::from(2);
    }
    let memory =
        match hourwing_cluster::memory::MemoryBudget::detect(memory_percent, memory_limit_mib)
            .and_then(|budget| budget.with_label_cap(label_cache_mib))
        {
            Ok(budget) => budget,
            Err(error) => {
                eprintln!("hourwing: {error}");
                return ExitCode::from(2);
            }
        };
    let node_role = match role_arg.as_deref() {
        Some(raw) => match NodeRole::parse(raw) {
            Ok(role) => Some(role),
            Err(e) => {
                eprintln!("hourwing: {e}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };
    let is_gateway_mode = node_role == Some(NodeRole::Gateway);
    let product_requested = tablet_config.is_some()
        || tablet_node.is_some()
        || peer_tls_dir.is_some()
        || peer_listen.is_some()
        || tablet_bootstrap
        || node_role.is_some();
    if is_gateway_mode {
        if tablet_config.is_none()
            || peer_tls_dir.is_none()
            || tablet_cluster_dir.is_some()
            || tablet_node.is_some()
            || peer_listen.is_some()
            || tablet_bootstrap
            || tablet_nodes.is_some()
            || tablet_count.is_some()
            || retention_period.is_some()
        {
            usage();
        }
    } else if product_requested
        && (tablet_cluster_dir.is_none()
            || tablet_config.is_none()
            || tablet_node.is_none()
            || peer_tls_dir.is_none()
            || tablet_nodes.is_some()
            || tablet_count.is_some())
    {
        usage();
    }
    let sm_interval_ms = match self_monitoring_interval.as_deref() {
        Some(spec) => match hourwing_cluster::parse_retention_duration_ms(spec) {
            Ok(ms) => Some(ms),
            Err(e) => {
                eprintln!("hourwing: {e}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };
    if is_gateway_mode {
        let (Some(manifest), Some(tls_dir)) = (tablet_config, peer_tls_dir) else {
            usage();
        };
        let options = ProductOpenOptions {
            memory,
            role: NodeRole::Gateway,
            retention_override_ms: None,
            self_monitoring_override: self_monitoring.then_some(true),
            self_monitoring_interval_ms: sm_interval_ms,
            allow_anonymous,
            peer_listen: None,
        };
        let gateway = match GatewayNode::open(&manifest, &tls_dir, options) {
            Ok(gw) => gw,
            Err(e) => {
                tracing::error!(error = %e, "cannot open the gateway");
                return ExitCode::FAILURE;
            }
        };
        let rt = runtime(threads);
        let result = rt.block_on(gateway.serve(&listen));
        drop(rt);
        return match result.and(gateway.close()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!(error = %e, "gateway stopped with an error");
                ExitCode::FAILURE
            }
        };
    }
    let Some(cluster_dir) = tablet_cluster_dir else {
        usage();
    };
    let retention_ms = match retention_period.as_deref() {
        Some(spec) => match hourwing_cluster::parse_retention_duration_ms(spec) {
            Ok(ms) => Some(ms),
            Err(e) => {
                eprintln!("hourwing: {e}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };
    if let (Some(manifest), Some(node), Some(tls_dir)) = (tablet_config, tablet_node, peer_tls_dir)
    {
        let options = ProductOpenOptions {
            memory,
            role: node_role.unwrap_or(NodeRole::All),
            retention_override_ms: retention_ms,
            self_monitoring_override: self_monitoring.then_some(true),
            self_monitoring_interval_ms: sm_interval_ms,
            allow_anonymous,
            peer_listen,
        };
        let product = match ProductNode::open_with_options(
            cluster_dir,
            &manifest,
            &tls_dir,
            node,
            tablet_bootstrap,
            options,
        ) {
            Ok(product) => product,
            Err(e) => {
                tracing::error!(error = %e, "cannot open the storage node");
                return ExitCode::FAILURE;
            }
        };
        let rt = runtime(threads);
        let result = rt.block_on(product.serve(&listen));
        drop(rt);
        return match result.and(product.close()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!(error = %e, "storage node stopped with an error");
                ExitCode::FAILURE
            }
        };
    }
    let mut cfg = ClusterRuntimeConfig::new(cluster_dir);
    cfg.memory = memory;
    cfg.allow_anonymous = allow_anonymous;
    if let Some(n) = tablet_nodes {
        cfg.node_count = n;
    }
    if let Some(m) = tablet_count {
        cfg.tablet_count = m;
    }
    if let Some(ms) = retention_ms {
        cfg.pool_config.retention_period_ms = Some(ms);
    }
    if self_monitoring {
        cfg.self_monitoring.enabled = true;
    }
    if let Some(ms) = sm_interval_ms {
        cfg.self_monitoring.interval_ms = ms;
    }
    let cluster_rt = match ClusterRuntime::open(cfg) {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(error = %e, "cannot open the tablet cluster");
            return ExitCode::FAILURE;
        }
    };
    let rt = runtime(threads);
    let listen_clone = listen.clone();
    let serve_rt = cluster_rt.clone();
    let res = rt.block_on(async move {
        let (stop_sm, sm_task) = hourwing_cluster::product::spawn_self_monitoring_if_enabled(
            serve_rt.clone(),
            listen_clone,
        );
        let serve_res = hourwing_cluster::http_server::serve_cluster_http(serve_rt, &listen).await;
        if let Some(tx) = stop_sm {
            let _ = tx.send(());
        }
        if let Some(task) = sm_task {
            let _ = task.await;
        }
        serve_res
    });
    if let Err(e) = &res {
        tracing::error!(error = %e, "tablet cluster stopped with an error");
    }
    drop(rt);
    if let Err(e) = cluster_rt.close() {
        tracing::error!(error = %e, "tablet cluster close failed");
        return ExitCode::FAILURE;
    }
    if res.is_err() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn runtime(threads: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn cert(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut out = None;
    let mut nodes = None;
    let mut revoke = None;
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--out" if out.is_none() => out = Some(PathBuf::from(value)),
            "--nodes" if nodes.is_none() => nodes = Some(value.parse().unwrap_or_else(|_| usage())),
            "--revoke" if revoke.is_none() => revoke = Some(value),
            _ => usage(),
        }
    }
    let out = out.unwrap_or_else(|| usage());
    if let Some(target) = revoke {
        if nodes.is_some() {
            usage();
        }
        return revoke_certificate(&out, &target);
    }
    match hourwing_cluster::product::create_peer_certificates_for_nodes(&out, nodes.unwrap_or(3)) {
        Ok(created) => {
            for dir in &created {
                println!("created {}", dir.display());
            }
            if created.is_empty() {
                println!("all peer TLS identities already exist in {}", out.display());
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("hourwing: {error}");
            ExitCode::FAILURE
        }
    }
}

fn revoke_certificate(out: &std::path::Path, target: &str) -> ExitCode {
    let done = match hourwing_cluster::product::revoke_peer_certificate(out, target) {
        Ok(done) => done,
        Err(error) => {
            eprintln!("hourwing: {error}");
            return ExitCode::FAILURE;
        }
    };
    let name = if done.name.is_empty() {
        "certificate"
    } else {
        &done.name
    };
    if done.newly {
        println!(
            "revoked {name} (serial {}); {} now lists {} certificate(s)",
            done.serial,
            out.join("crl.pem").display(),
            done.revoked
        );
    } else {
        println!("{name} (serial {}) was already revoked", done.serial);
    }
    if let Some(moved) = &done.moved {
        println!("moved its identity directory to {}", moved.display());
    }
    for dir in &done.updated {
        println!("updated {}", dir.join("crl.pem").display());
    }
    println!("Copy crl.pem into the identity directory of every running node and gateway; each rereads it within two seconds and closes connections with the revoked certificate.");
    if done.moved.is_some() {
        println!(
            "Run `hourwing cert --out {} --nodes N` to issue a replacement identity.",
            out.display()
        );
    }
    ExitCode::SUCCESS
}

// The caller selects the node by its working directory. Do not open a store,
// acquire a writer lock, repair the tail, or expose decoder errors or the image.
fn offline_raft_check(mut args: impl Iterator<Item = String>) -> ExitCode {
    let summary = match args.next().as_deref() {
        None => false,
        Some("--summary") if args.next().is_none() => true,
        _ => return ExitCode::from(2),
    };
    let path = std::path::Path::new("./raft-state.json");
    let Ok(image) = hourwing_cluster::control_plane::read_raft_state_image(path) else {
        eprintln!("hourwing: cannot validate Raft storage");
        return ExitCode::FAILURE;
    };
    if summary {
        let Ok(state) = serde_json::from_slice::<serde_json::Value>(&image) else {
            return ExitCode::FAILURE;
        };
        let Some(log) = state["log"].as_object() else {
            return ExitCode::FAILURE;
        };
        let report = serde_json::json!({
            "log_empty": log.is_empty(),
            "vote": state["vote"],
            "committed": state["committed"],
        });
        println!("{report}");
    } else {
        println!(
            "hourwing-offline-raft-v1 {}",
            hourwing_cluster::version::RELEASE
        );
    }
    ExitCode::SUCCESS
}

fn backup_inspect_cli(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut node_dir: Option<PathBuf> = None;
    while let Some(flag) = args.next() {
        let (k, v) = match flag.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (flag, None),
        };
        match k.as_str() {
            "--node-dir" if node_dir.is_none() => {
                let value = v.or_else(|| args.next()).unwrap_or_else(|| usage());
                node_dir = Some(PathBuf::from(value));
            }
            _ => usage(),
        }
    }
    let node_dir = node_dir.unwrap_or_else(|| usage());
    match hourwing_cluster::backup_inspect::inspect_backup_node_dir(&node_dir) {
        Ok(report) => match serde_json::to_string_pretty(&report) {
            Ok(json) => {
                println!("{json}");
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("hourwing backup-inspect: serialize output: {err}");
                ExitCode::FAILURE
            }
        },
        Err(error) => {
            eprintln!("hourwing backup-inspect: {error}");
            ExitCode::FAILURE
        }
    }
}
