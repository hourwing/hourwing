// SPDX-License-Identifier: Apache-2.0
//! Same-disk recovery of the full static shards from the online handoff.

use super::*;

pub(super) struct AtCap {
    pub scope: ScopeId,
    pub tablet_series: BTreeMap<u64, TabletSeriesSet>,
    pub pre_placements: BTreeMap<u64, TabletPlacement>,
    pub post_placements: BTreeMap<u64, TabletPlacement>,
    pub expected_pairs: BTreeMap<u64, (u64, u64)>,
    pub ledger: ConfirmedLedger,
    pub rejected_ids: BTreeSet<String>,
    pub query_secs: Vec<i64>,
}

impl AtCap {
    fn assert_full(&self, nodes: &[Node], stage: &str) {
        let state = raft_disk_state(&nodes[0]);
        assert_eq!(catalog_placements(&state), self.post_placements, "{stage}");
        let tablets = self.tablet_series.keys().copied().collect();
        assert_eq!(
            verify_dual_replica_watermarks(nodes, &state, &tablets),
            self.expected_pairs,
            "{stage}: unexpected epoch or committed/durable prefix"
        );
        assert_active_counts(nodes, self.scope, &self.post_placements, SHARD_LIMIT, stage);
        assert_eq!(self.ledger.len() as u64, MAX_ACTIVE_SERIES, "{stage}");
        for ingress in [&nodes[0], &nodes[3]] {
            assert_cardinality_status(ingress, MAX_ACTIVE_SERIES, stage);
            assert_export_exact(ingress, &self.ledger, &self.rejected_ids, stage);
            assert_raw_promql_exact(
                ingress,
                &self.ledger,
                &self.rejected_ids,
                &self.query_secs,
                stage,
            );
        }
    }

    fn reopen(&self, nodes: &mut [Node], config: &Path) {
        assert_eq!(nodes.len(), 4);
        // kill() waits for exit. Finish the whole stop pass before reopening any disk.
        let stopped: Vec<_> = nodes
            .iter_mut()
            .map(|node| (node.kill(), node.dir.join("disk").canonicalize().unwrap()))
            .collect();
        for node in nodes.iter_mut() {
            node.start(config, false);
        }
        wait_for_ready_ingresses(nodes);
        let state = wait_for_dual_coverage(&nodes[0], "both copies after four-node restart");
        let version = state["catalog"]["catalog_version"].as_u64().unwrap();
        wait_for_catalog_synced(nodes, version, 4);
        for (node, (old_pid, disk)) in nodes.iter().zip(stopped) {
            let status = node.status().unwrap();
            let pid = node.child.as_ref().unwrap().id();
            assert_ne!(pid, old_pid, "node {} did not restart", node.id);
            assert_eq!(status["storage"]["pid"], pid, "node {}", node.id);
            assert_eq!(
                status["storage"]["directory"],
                disk.to_str().unwrap(),
                "node {} reopened a different disk",
                node.id
            );
            let raft = &status["raft"];
            assert_eq!(raft["members"], json!([1, 2, 3]), "node {}", node.id);
            assert_eq!(raft["learners"], json!([4]), "node {}", node.id);
            assert_eq!(
                raft["routes"][QUOTA_ROUTE_KEY], self.scope.0,
                "node {}",
                node.id
            );
            assert_eq!(raft["cluster_version"], 1, "expected static shard quotas");
            // Wait for leases on reads only. Every probe below must pass on its first response.
            wait_for_query_readiness(node, QUOTA_ROUTE, METRIC, &[]);
        }
        assert_eq!(
            select_tablet_series(self.scope, &state),
            self.tablet_series,
            "restart changed the tablet routing of the original identities"
        );
    }

    pub(super) fn verify(mut self, nodes: &mut [Node], config: &Path) {
        self.reopen(nodes, config);
        self.assert_full(nodes, "recovered before writes");

        let waves = [
            ("restart via original primary", 500.0),
            ("restart via node 4", 600.0),
        ];
        for (wave, (stage, base)) in waves.into_iter().enumerate() {
            let ingress = |tid: u64| match wave {
                0 => &nodes[(self.pre_placements[&tid].primary - 1) as usize],
                _ => &nodes[3],
            };
            let secs = self.query_secs.last().unwrap() + 10;
            let ms = secs * 1000;

            // Probe every shard before any continuation can rebuild missing quota state.
            for (&tid, set) in &self.tablet_series {
                write_single_expect_active_429(
                    ingress(tid),
                    &set.restart_probes[wave],
                    ms,
                    900.0 + base + tid as f64,
                    self.post_placements[&tid].primary,
                    &mut self.rejected_ids,
                    &format!("{stage} over-limit tablet {tid}"),
                );
            }
            assert_eq!(
                acknowledged_pairs(nodes),
                self.expected_pairs,
                "{stage}: 429 advanced a watermark"
            );
            assert_active_counts(nodes, self.scope, &self.post_placements, SHARD_LIMIT, stage);

            for (&tid, set) in &self.tablet_series {
                for (id, offset) in [(&set.orig_a, 0.25), (&set.orig_b, 0.5), (&set.fill_c, 0.75)] {
                    write_single_ok(
                        ingress(tid),
                        id,
                        ms,
                        base + tid as f64 + offset,
                        &mut self.ledger,
                        &format!("{stage} continuation tablet {tid}"),
                    );
                    self.expected_pairs.get_mut(&tid).unwrap().1 += 1;
                }
            }
            self.query_secs.push(secs);
            self.assert_full(nodes, stage);
        }
    }
}
