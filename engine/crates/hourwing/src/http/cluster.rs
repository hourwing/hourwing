//! Product entry for the fixed three-member cluster.

use super::*;
use hourwing::cluster_store::{ClusterStore, Member};
use std::path::PathBuf;
use std::sync::Mutex;

mod config;
mod failover;
mod net;
mod protocol;
mod repair;
mod routes;

use config::{parse_member, Config};
use repair::Repair;

#[derive(Default)]
pub(crate) struct Args {
    pub config: Option<PathBuf>,
    pub node: Option<String>,
    pub dir: Option<PathBuf>,
    pub init: bool,
    pub status: bool,
    pub repair_history: bool,
    pub compact_archive: bool,
}

impl Args {
    pub fn requested(&self) -> bool {
        self.config.is_some()
            || self.node.is_some()
            || self.dir.is_some()
            || self.init
            || self.status
            || self.repair_history
            || self.compact_archive
    }

    pub fn run(&self, listen: &str, threads: usize) -> Result<(), String> {
        let (Some(file), Some(member), Some(root)) = (&self.config, &self.node, &self.dir) else {
            return Err(
                "cluster mode requires --cluster-config, --cluster-node and --cluster-dir".into(),
            );
        };
        if self.init && self.status {
            return Err("choose one of --cluster-init and --cluster-status".into());
        }
        if self.compact_archive && (self.init || self.status || self.repair_history) {
            return Err("--cluster-compact-archive is exclusive with other cluster actions".into());
        }
        let member = parse_member(member)?;
        if self.repair_history && (member != Member::C || self.init || self.status) {
            return Err("--cluster-repair-history requires a cluster server on member C".into());
        }
        let cfg = Config::load(file, member)?;
        if self.compact_archive {
            let report =
                ClusterStore::compact_archive_at(root, cfg.storage()).map_err(|e| e.to_string())?;
            let report = serde_json::to_string(&report).map_err(|e| e.to_string())?;
            println!("{report}");
            return Ok(());
        }
        if self.init {
            return ClusterStore::initialize(root, cfg.storage()).map_err(|e| e.to_string());
        }
        if self.status {
            let status = ClusterStore::status_at(root, cfg.storage()).map_err(|e| e.to_string())?;
            let status = serde_json::to_string(&status).map_err(|e| e.to_string())?;
            println!("{status}");
            return Ok(());
        }
        let mut store = ClusterStore::open(root, cfg.storage()).map_err(|e| e.to_string())?;
        let repair = if self.repair_history {
            store.enable_history_repair().map_err(|e| e.to_string())?;
            Some(Repair::default())
        } else {
            None
        };
        let node = Arc::new(Node::new(cfg, store, repair));
        let runtime = crate::runtime(threads);
        let result = runtime.block_on(routes::serve(node.clone(), listen));
        drop(runtime);
        let close = node.apply(|store| store.close()).map_err(|e| e.to_string());
        result.and(close)
    }
}

struct Node {
    config: Config,
    store: Mutex<ClusterStore>,
    order: tokio::sync::Mutex<()>,
    writes: Arc<Semaphore>,
    read_checks: Semaphore,
    repair: Option<Repair>,
}

impl Node {
    fn new(config: Config, store: ClusterStore, repair: Option<Repair>) -> Self {
        Self {
            config,
            store: Mutex::new(store),
            order: tokio::sync::Mutex::new(()),
            writes: Arc::new(Semaphore::new(32)),
            read_checks: Semaphore::new(16),
            repair,
        }
    }

    fn member(&self) -> Member {
        self.config.member
    }

    fn apply<R>(
        &self,
        action: impl FnOnce(&mut ClusterStore) -> Result<R, Error>,
    ) -> Result<R, Error> {
        action(
            &mut *self
                .store
                .lock()
                .map_err(|_| unavailable("cluster store lock poisoned"))?,
        )
    }

    async fn disk<R: Send + 'static>(
        self: &Arc<Self>,
        action: impl FnOnce(&mut ClusterStore) -> Result<R, Error> + Send + 'static,
    ) -> Result<R, Error> {
        let node = self.clone();
        tokio::task::spawn_blocking(move || node.apply(action))
            .await
            .map_err(|e| unavailable(format!("cluster store task: {e}")))?
    }
}

fn unavailable(message: impl Into<Arc<str>>) -> Error {
    Error::Failed(message.into())
}
