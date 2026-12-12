// SPDX-License-Identifier: Apache-2.0
//! Standalone 3-node RF=2 distributed tablet cluster runner compatible with `replay.py`
//! (`--data-dir DIR [--listen ADDR] [--allow-anonymous] [--threads N] [--nodes 3] [--tablets 8]`).
//! Logs follow `HOURWING_LOG_FORMAT` and `HOURWING_LOG`, as for `hourwing`.

use hourwing_cluster::http_server::serve_cluster_http;
use hourwing_cluster::runtime::{ClusterRuntime, ClusterRuntimeConfig};
use std::path::PathBuf;
use std::process::ExitCode;

fn usage() -> ! {
    eprintln!(
        "usage: hourwing-tablet-cluster --data-dir DIR [--listen ADDR] [--allow-anonymous] [--threads N] [--nodes 3] [--tablets 8]"
    );
    std::process::exit(2);
}

#[global_allocator]
static ALLOCATOR: hourwing_cluster::ProcessAllocator = hourwing_cluster::ProcessAllocator;

fn main() -> ExitCode {
    let mut data_dir: Option<PathBuf> = None;
    let mut listen = "127.0.0.1:9201".to_owned();
    let mut allow_anonymous = false;
    let mut threads: usize = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let mut nodes: usize = 3;
    let mut tablets: u16 = 8;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let (key, inline_val) = match arg.split_once('=') {
            Some((k, v)) => (k.to_owned(), Some(v.to_owned())),
            None => (arg.clone(), None),
        };
        let mut next_val = || {
            inline_val
                .clone()
                .or_else(|| args.next())
                .unwrap_or_else(|| usage())
        };
        match key.as_str() {
            "--data-dir" | "--tablet-cluster-dir" => data_dir = Some(PathBuf::from(next_val())),
            "--listen" => listen = next_val(),
            "--allow-anonymous" if inline_val.is_none() => allow_anonymous = true,
            "--threads" => threads = next_val().parse().unwrap_or_else(|_| usage()),
            "--nodes" | "--tablet-nodes" => nodes = next_val().parse().unwrap_or_else(|_| usage()),
            "--tablets" | "--tablet-count" => {
                tablets = next_val().parse().unwrap_or_else(|_| usage());
            }
            "-h" | "--help" => usage(),
            _ => {
                eprintln!("unknown argument {arg}");
                usage();
            }
        }
    }

    let cluster_dir = data_dir.unwrap_or_else(|| usage());
    if let Err(error) = hourwing_cluster::logging::init(None, None) {
        eprintln!("hourwing: {error}");
        return ExitCode::from(2);
    }
    let mut config = ClusterRuntimeConfig::new(cluster_dir);
    config.node_count = nodes;
    config.tablet_count = tablets;
    config.allow_anonymous = allow_anonymous;

    let runtime = match ClusterRuntime::open(config) {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(error = %err, "cannot open the tablet cluster");
            return ExitCode::FAILURE;
        }
    };

    let tokio_rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(error = %err, "cannot start the tokio runtime");
            return ExitCode::FAILURE;
        }
    };

    let serve_res = tokio_rt.block_on(serve_cluster_http(runtime.clone(), &listen));
    if let Err(err) = &serve_res {
        tracing::error!(error = %err, "tablet cluster stopped with an error");
    }
    drop(tokio_rt);

    if let Err(err) = runtime.close() {
        tracing::error!(error = %err, "tablet cluster close failed");
        return ExitCode::FAILURE;
    }

    if serve_res.is_err() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
