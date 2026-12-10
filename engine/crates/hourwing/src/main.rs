//! Hourwing server.
//!
//! ```text
//! hourwing --data-dir DIR [--listen 127.0.0.1:9201] [--threads N]
//! hourwing --shard-dir ROOT --init-shards
//! hourwing --cluster-config FILE --cluster-node A|B|C --cluster-dir DIR [--cluster-init|--cluster-status|--listen ADDR]
//! hourwing --cluster-config FILE --cluster-node A|B|C --cluster-dir DIR --cluster-compact-archive
//! hourwing --cluster-config FILE --cluster-node C --cluster-dir DIR --cluster-repair-history [--listen ADDR]
//! hourwing --shard-dir ROOT [--listen 127.0.0.1:9201] [--threads N]
//! hourwing --successor-dir DIR --contract FILE --role ROLE --config-sha HEX --seed-sha HEX
//! hourwing fence --shard-dir ROOT SHARD FLOOR
//! hourwing fence --data-dir DIR --contract FILE --role secondary --floor FLOOR
//! ```
//! Endpoints: `POST /api/v1/write`, `POST /api/v1/read`, `GET /api/v1/metadata`,
//! `/api/v1/export`, `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`,
//! `GET /api/v1/status/tsdb`, `GET /api/v1/status/tsdb/blocks`,
//! `/api/v1/series/count`, `/health`, `/metrics`, `/internal/force_merge`, `/internal/checkpoint`.

mod http;
#[cfg(unix)]
mod offline;
mod status_cli;

#[cfg(unix)]
use hourwing::shards::ShardSet;
use hourwing_engine::store::{Store, StoreConfig};
use hourwing_faultfs::RealFs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

fn usage() -> ! {
    eprintln!("usage: hourwing --data-dir DIR [--listen ADDR] [--threads N]");
    eprintln!(
        "       hourwing --tablet-cluster-dir DIR [--tablet-nodes N] [--tablet-count M] [--retention-period DUR] [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--threads N]"
    );
    eprintln!("       hourwing --tablet-cluster-dir DIR --tablet-config FILE --tablet-node ID --tablet-peer-key-file FILE [--role all|storage] [--tablet-bootstrap] [--retention-period DUR] [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--threads N]");
    eprintln!("       hourwing --role gateway --tablet-config FILE --tablet-peer-key-file FILE [--self-monitoring] [--self-monitoring-interval DUR] [--listen ADDR] [--threads N]");
    eprintln!(
        "       hourwing status [--url http://127.0.0.1:9201] [--json] [--bearer-token-file PATH]"
    );
    #[cfg(unix)]
    eprintln!("       hourwing --shard-dir ROOT [--listen ADDR] [--threads N]");
    #[cfg(unix)]
    eprintln!("       hourwing --shard-dir ROOT --init-shards");
    #[cfg(unix)]
    {
        eprintln!("       hourwing --cluster-config FILE --cluster-node A|B|C --cluster-dir DIR [--cluster-init|--cluster-status|--listen ADDR]");
        eprintln!("       hourwing --cluster-config FILE --cluster-node A|B|C --cluster-dir DIR --cluster-compact-archive");
        eprintln!("       hourwing --cluster-config FILE --cluster-node C --cluster-dir DIR --cluster-repair-history [--listen ADDR]");
        eprintln!("       hourwing --successor-dir DIR --contract FILE --role primary|secondary --config-sha HEX --seed-sha HEX [--listen LOOPBACK:PORT] [--threads N]");
        eprintln!("       hourwing fence --shard-dir ROOT SHARD FLOOR");
        eprintln!(
            "       hourwing fence --data-dir DIR --contract FILE --role secondary --floor FLOOR"
        );
    }
    #[cfg(all(unix, debug_assertions))]
    eprintln!("       hourwing --shard-dir ROOT --inspect-shard-store SHARD:ROLE");
    std::process::exit(2);
}

#[global_allocator]
static ALLOCATOR: hourwing_cluster::ProcessAllocator = hourwing_cluster::ProcessAllocator;

fn main() -> ExitCode {
    let mut data_dir: Option<PathBuf> = None;
    let mut tablet_cluster_dir: Option<PathBuf> = None;
    let mut tablet_nodes: Option<usize> = None;
    let mut tablet_count: Option<u16> = None;
    let mut tablet_config: Option<PathBuf> = None;
    let mut tablet_node: Option<u64> = None;
    let mut tablet_peer_key_file: Option<PathBuf> = None;
    let mut tablet_bootstrap = false;
    let mut retention_period: Option<String> = None;
    let mut role_arg: Option<String> = None;
    let mut self_monitoring = false;
    let mut self_monitoring_interval: Option<String> = None;
    #[cfg(unix)]
    let mut shard_dir: Option<PathBuf> = None;
    #[cfg(unix)]
    let mut init_shards = false;
    #[cfg(all(unix, debug_assertions))]
    let mut inspect_shard = None;
    #[cfg(unix)]
    let mut successor = offline::SuccessorArgs::default();
    #[cfg(unix)]
    let mut cluster = http::cluster::Args::default();
    #[cfg(unix)]
    let mut server_options = false;
    let mut listen = "127.0.0.1:9201".to_string();
    let mut threads: usize = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let mut args = std::env::args().skip(1).peekable();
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
    #[cfg(unix)]
    if args.peek().is_some_and(|arg| arg == "fence") {
        args.next();
        return report(offline::fence(args));
    }
    while let Some(a) = args.next() {
        let (k, v) = match a.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (a.clone(), None),
        };
        let mut val = || v.clone().or_else(|| args.next()).unwrap_or_else(|| usage());
        match k.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(val())),
            "--tablet-cluster-dir" => tablet_cluster_dir = Some(PathBuf::from(val())),
            "--tablet-config" => tablet_config = Some(PathBuf::from(val())),
            "--tablet-node" => tablet_node = Some(val().parse().unwrap_or_else(|_| usage())),
            "--tablet-peer-key-file" => tablet_peer_key_file = Some(PathBuf::from(val())),
            "--tablet-bootstrap" if v.is_none() => tablet_bootstrap = true,
            "--retention-period" => retention_period = Some(val()),
            "--self-monitoring" if v.is_none() => self_monitoring = true,
            "--self-monitoring-interval" => self_monitoring_interval = Some(val()),
            "--tablet-nodes" => {
                tablet_nodes = Some(val().parse().unwrap_or_else(|_| usage()));
            }
            "--tablet-count" => {
                tablet_count = Some(val().parse().unwrap_or_else(|_| usage()));
            }
            #[cfg(unix)]
            "--shard-dir" => shard_dir = Some(PathBuf::from(val())),
            #[cfg(unix)]
            "--init-shards" if v.is_none() => init_shards = true,
            #[cfg(all(unix, debug_assertions))]
            "--inspect-shard-store" => inspect_shard = Some(val()),
            #[cfg(unix)]
            "--cluster-config" => cluster.config = Some(PathBuf::from(val())),
            #[cfg(unix)]
            "--cluster-node" => cluster.node = Some(val()),
            #[cfg(unix)]
            "--cluster-dir" => cluster.dir = Some(PathBuf::from(val())),
            #[cfg(unix)]
            "--cluster-init" if v.is_none() => cluster.init = true,
            #[cfg(unix)]
            "--cluster-status" if v.is_none() => cluster.status = true,
            #[cfg(unix)]
            "--cluster-repair-history" if v.is_none() => cluster.repair_history = true,
            #[cfg(unix)]
            "--cluster-compact-archive" if v.is_none() => cluster.compact_archive = true,
            "--listen" => {
                #[cfg(unix)]
                {
                    server_options = true;
                }
                listen = val();
            }
            "--threads" => {
                #[cfg(unix)]
                {
                    server_options = true;
                }
                threads = val().parse().unwrap_or_else(|_| usage());
            }
            #[cfg(unix)]
            "--successor-dir" => successor.dir = Some(PathBuf::from(val())),
            #[cfg(unix)]
            "--contract" => successor.contract = Some(PathBuf::from(val())),
            "--role" => role_arg = Some(val()),
            #[cfg(unix)]
            "--config-sha" => successor.config_sha = Some(val()),
            #[cfg(unix)]
            "--seed-sha" => successor.seed_sha = Some(val()),
            "-h" | "--help" => usage(),
            _ => {
                eprintln!("unknown argument {a}");
                usage()
            }
        }
    }
    #[cfg(unix)]
    {
        let is_successor_role = role_arg
            .as_deref()
            .is_some_and(|r| matches!(r, "primary" | "secondary"));
        if successor.requested() || is_successor_role {
            successor.role = role_arg.take();
        }
    }
    let node_role = match role_arg.as_deref() {
        Some(raw) => match hourwing_cluster::NodeRole::parse(raw) {
            Ok(role) => Some(role),
            Err(e) => {
                eprintln!("hourwing: {e}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };
    let is_gateway_mode = node_role == Some(hourwing_cluster::NodeRole::Gateway);
    let product_requested = tablet_config.is_some()
        || tablet_node.is_some()
        || tablet_peer_key_file.is_some()
        || tablet_bootstrap
        || node_role.is_some();
    if is_gateway_mode {
        if tablet_config.is_none()
            || tablet_peer_key_file.is_none()
            || tablet_cluster_dir.is_some()
            || tablet_node.is_some()
            || tablet_bootstrap
            || tablet_nodes.is_some()
            || tablet_count.is_some()
            || data_dir.is_some()
            || retention_period.is_some()
        {
            usage();
        }
    } else if product_requested
        && (tablet_cluster_dir.is_none()
            || tablet_config.is_none()
            || tablet_node.is_none()
            || tablet_peer_key_file.is_none()
            || tablet_nodes.is_some()
            || tablet_count.is_some())
    {
        usage();
    }
    #[cfg(unix)]
    {
        #[cfg(not(debug_assertions))]
        let inspect_shard: Option<String> = None;
        if cluster.requested() {
            if data_dir.is_some()
                || tablet_cluster_dir.is_some()
                || shard_dir.is_some()
                || init_shards
                || inspect_shard.is_some()
                || successor.requested()
            {
                usage();
            }
            if cluster.compact_archive && server_options {
                return report(Err(
                    "--cluster-compact-archive is offline and takes no server options",
                ));
            }
            return report(cluster.run(&listen, threads));
        }
        if successor.requested() {
            if data_dir.is_some()
                || tablet_cluster_dir.is_some()
                || shard_dir.is_some()
                || init_shards
                || inspect_shard.is_some()
            {
                usage();
            }
            return report(successor.serve(&listen, threads));
        }
        if let Some(root) = shard_dir {
            if data_dir.is_some()
                || tablet_cluster_dir.is_some()
                || (init_shards && inspect_shard.is_some())
            {
                usage();
            }
            if init_shards {
                return report(ShardSet::initialize(&root));
            }
            #[cfg(debug_assertions)]
            if let Some(which) = inspect_shard.as_deref() {
                return report(ShardSet::inspect_store(&root, which));
            }
            let shards = match ShardSet::open(&root) {
                Ok(shards) => Arc::new(shards),
                Err(error) => return report(Err(error)),
            };
            let rt = runtime(threads);
            let result = rt.block_on(http::serve_shards(shards.clone(), &listen));
            drop(rt);
            let closed = shards.close();
            return report(result.and(closed.map_err(|error| error.to_string())));
        }
        if init_shards || inspect_shard.is_some() {
            usage();
        }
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
        let (Some(manifest), Some(key)) = (tablet_config, tablet_peer_key_file) else {
            usage();
        };
        let options = hourwing_cluster::product::ProductOpenOptions {
            role: hourwing_cluster::NodeRole::Gateway,
            retention_override_ms: None,
            self_monitoring_override: self_monitoring.then_some(true),
            self_monitoring_interval_ms: sm_interval_ms,
        };
        let gateway = match hourwing_cluster::product::GatewayNode::open(&manifest, &key, options) {
            Ok(gw) => gw,
            Err(e) => {
                eprintln!("hourwing: {e}");
                return ExitCode::FAILURE;
            }
        };
        let rt = runtime(threads);
        let result = rt.block_on(gateway.serve(&listen));
        drop(rt);
        return match result.and(gateway.close()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("hourwing: {e}");
                ExitCode::FAILURE
            }
        };
    }
    if let Some(cluster_dir) = tablet_cluster_dir {
        if data_dir.is_some() {
            usage();
        }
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
        if let (Some(manifest), Some(node), Some(key)) =
            (tablet_config, tablet_node, tablet_peer_key_file)
        {
            let options = hourwing_cluster::product::ProductOpenOptions {
                role: node_role.unwrap_or(hourwing_cluster::NodeRole::All),
                retention_override_ms: retention_ms,
                self_monitoring_override: self_monitoring.then_some(true),
                self_monitoring_interval_ms: sm_interval_ms,
            };
            let product = match hourwing_cluster::product::ProductNode::open_with_options(
                cluster_dir,
                &manifest,
                &key,
                node,
                tablet_bootstrap,
                options,
            ) {
                Ok(product) => product,
                Err(e) => {
                    eprintln!("hourwing: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let rt = runtime(threads);
            let result = rt.block_on(product.serve(&listen));
            drop(rt);
            return match result.and(product.close()) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("hourwing: {e}");
                    ExitCode::FAILURE
                }
            };
        }
        let mut cfg = hourwing_cluster::runtime::ClusterRuntimeConfig::new(cluster_dir);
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
        let cluster_rt = match hourwing_cluster::runtime::ClusterRuntime::open(cfg) {
            Ok(rt) => rt,
            Err(e) => {
                eprintln!("hourwing: cannot open tablet cluster: {e}");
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
            let serve_res =
                hourwing_cluster::http_server::serve_cluster_http(serve_rt, &listen).await;
            if let Some(tx) = stop_sm {
                let _ = tx.send(());
            }
            if let Some(task) = sm_task {
                let _ = task.await;
            }
            serve_res
        });
        if let Err(e) = &res {
            eprintln!("hourwing: {e}");
        }
        drop(rt);
        if let Err(e) = cluster_rt.close() {
            eprintln!("hourwing: close failed: {e}");
            return ExitCode::FAILURE;
        }
        return if res.is_err() {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        };
    }
    if tablet_nodes.is_some()
        || tablet_count.is_some()
        || retention_period.is_some()
        || self_monitoring
        || self_monitoring_interval.is_some()
    {
        usage();
    }
    let data_dir = data_dir.unwrap_or_else(|| usage());
    let t0 = std::time::Instant::now();
    let store = match Store::open(RealFs::default(), &data_dir, StoreConfig::default()) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("hourwing: cannot open {}: {e}", data_dir.display());
            return ExitCode::FAILURE;
        }
    };
    let st = store.stats();
    eprintln!(
        "hourwing: opened {} in {:.3}s: {} series, {} disk parts, {} staged rows replayed",
        data_dir.display(),
        t0.elapsed().as_secs_f64(),
        st.series,
        st.disk_parts,
        st.staged_rows
    );
    let rt = runtime(threads);
    let res = rt.block_on(http::serve(store.clone(), &listen));
    if let Err(e) = &res {
        eprintln!("hourwing: {e}");
    }
    drop(rt);
    let t0 = std::time::Instant::now();
    match store.close() {
        Ok(()) => eprintln!(
            "hourwing: closed cleanly in {:.3}s",
            t0.elapsed().as_secs_f64()
        ),
        Err(e) => {
            eprintln!("hourwing: close failed: {e}");
            return ExitCode::FAILURE;
        }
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

#[cfg(unix)]
fn report(result: Result<(), impl std::fmt::Display>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("hourwing: {error}");
            ExitCode::FAILURE
        }
    }
}
