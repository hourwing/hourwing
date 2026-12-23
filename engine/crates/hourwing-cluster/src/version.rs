// SPDX-License-Identifier: Apache-2.0
//! Compatibility versions of this build (`docs/design-proposals/rolling-upgrades.md`, TLA+
//! `ClusterVersion`).
//!
//! Two versions let processes of different builds run one cluster:
//!
//! - **Peer protocol**: chosen per connection. After the fixed preface a client offers the
//!   versions its build speaks and the server picks the newest version both speak, so a node
//!   or gateway of the next release talks to one of the previous release.
//! - **Cluster version**: recorded in the replicated control-plane catalog. It decides which
//!   Raft commands and on-disk formats any node may write. Until it is raised, every node
//!   writes only what the previous release reads, so a node can still roll back. The leader
//!   raises it by one once every storage node, Raft learners included, reports a build that
//!   runs the next version; after that, builds that cannot run it no longer start or join.

use serde::{Deserialize, Serialize};

/// The release of this build, as `hourwing --version` prints it and `PRESENCE` reports it.
pub const RELEASE: &str = env!("CARGO_PKG_VERSION");

/// A contiguous range of versions, both ends included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionRange {
    pub min: u16,
    pub max: u16,
}

impl VersionRange {
    pub const fn contains(self, version: u16) -> bool {
        self.min <= version && version <= self.max
    }

    /// The newest version in both ranges.
    pub fn newest_common(self, other: Self) -> Option<u16> {
        let newest = self.max.min(other.max);
        (newest >= self.min.max(other.min)).then_some(newest)
    }
}

impl std::fmt::Display for VersionRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.min == self.max {
            write!(f, "{}", self.min)
        } else {
            write!(f, "{}..={}", self.min, self.max)
        }
    }
}

/// Peer protocol versions this release speaks.
const PEER_PROTOCOL: VersionRange = VersionRange { min: 1, max: 1 };

/// Cluster versions this release runs: it reads and applies every command and on-disk format of
/// these versions, and writes those of the version in force.
const CLUSTER_VERSIONS: VersionRange = VersionRange { min: 1, max: 1 };

/// The cluster version of catalogs written before cluster versions existed.
pub const FIRST_CLUSTER_VERSION: u16 = 1;

/// Cluster version at which the A1 control-plane dynamic quota ledger activates atomically
/// once every storage node and Raft member announces support (W8 Step 10).
pub const A1_QUOTA_CLUSTER_VERSION: u16 = 2;

/// Returns `true` when `cluster_version` has crossed the A1 quota ledger activation barrier.
#[inline]
pub const fn supports_a1_quota_ledger(cluster_version: u16) -> bool {
    cluster_version >= A1_QUOTA_CLUSTER_VERSION
}

/// Peer protocol versions this process speaks.
pub fn peer_protocol() -> VersionRange {
    process_versions().0
}

/// Cluster versions this process runs.
pub fn cluster_versions() -> VersionRange {
    process_versions().1
}

/// The release's ranges. Debug builds accept `HOURWING_TEST_VERSIONS=peer=A..=B,cluster=C..=D`
/// so that tests can run processes that act as other releases; release builds ignore it.
fn process_versions() -> (VersionRange, VersionRange) {
    #[cfg(debug_assertions)]
    {
        static OVERRIDE: std::sync::OnceLock<(VersionRange, VersionRange)> =
            std::sync::OnceLock::new();
        *OVERRIDE.get_or_init(|| match std::env::var("HOURWING_TEST_VERSIONS") {
            Ok(spec) => parse_test_versions(&spec)
                .unwrap_or_else(|| panic!("invalid HOURWING_TEST_VERSIONS {spec:?}")),
            Err(_) => (PEER_PROTOCOL, CLUSTER_VERSIONS),
        })
    }
    #[cfg(not(debug_assertions))]
    {
        (PEER_PROTOCOL, CLUSTER_VERSIONS)
    }
}

#[cfg(any(debug_assertions, test))]
fn parse_test_versions(spec: &str) -> Option<(VersionRange, VersionRange)> {
    let range = |text: &str| {
        let (min, max) = text.split_once("..=")?;
        let range = VersionRange {
            min: min.parse().ok()?,
            max: max.parse().ok()?,
        };
        (1 <= range.min && range.min <= range.max).then_some(range)
    };
    let (mut peer, mut cluster) = (PEER_PROTOCOL, CLUSTER_VERSIONS);
    for part in spec.split(',') {
        match part.split_once('=')? {
            ("peer", text) => peer = range(text)?,
            ("cluster", text) => cluster = range(text)?,
            _ => return None,
        }
    }
    Some((peer, cluster))
}

/// What a storage node tells every voter about its build, with each `PRESENCE`. It is a message,
/// not replicated state, so readers ignore fields that later releases add.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildReport {
    pub release: String,
    pub cluster_versions: VersionRange,
    pub peer_protocol: VersionRange,
}

impl BuildReport {
    pub(crate) fn new(cluster_versions: VersionRange) -> Self {
        Self {
            release: RELEASE.to_owned(),
            cluster_versions,
            peer_protocol: peer_protocol(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_common_version_needs_an_overlap() {
        let range = |min, max| VersionRange { min, max };
        assert_eq!(range(1, 1).newest_common(range(1, 1)), Some(1));
        assert_eq!(range(1, 2).newest_common(range(1, 1)), Some(1));
        assert_eq!(range(2, 3).newest_common(range(1, 4)), Some(3));
        assert_eq!(range(2, 3).newest_common(range(1, 1)), None);
        assert_eq!(range(1, 2).to_string(), "1..=2");
        assert_eq!(range(3, 3).to_string(), "3");
    }

    /// A rolling upgrade needs every build to speak the previous release's peer protocol and run
    /// its cluster version, until the cluster version is raised.
    #[test]
    fn this_build_still_runs_the_previous_release() {
        for range in [PEER_PROTOCOL, CLUSTER_VERSIONS] {
            assert!(range.min >= 1 && range.min <= range.max, "{range}");
            assert!(
                range.contains(range.max.saturating_sub(1).max(1)),
                "{range}"
            );
        }
        assert!(CLUSTER_VERSIONS.contains(FIRST_CLUSTER_VERSION) || CLUSTER_VERSIONS.min > 1);
    }

    #[test]
    fn test_processes_may_act_as_other_releases() {
        let range = |min, max| VersionRange { min, max };
        assert_eq!(
            parse_test_versions("peer=1..=2,cluster=1..=3"),
            Some((range(1, 2), range(1, 3)))
        );
        assert_eq!(
            parse_test_versions("cluster=2..=2"),
            Some((PEER_PROTOCOL, range(2, 2)))
        );
        for invalid in ["", "peer=2..=1", "cluster=0..=1", "disk=1..=1", "peer=1"] {
            assert_eq!(parse_test_versions(invalid), None, "{invalid}");
        }
    }
}
