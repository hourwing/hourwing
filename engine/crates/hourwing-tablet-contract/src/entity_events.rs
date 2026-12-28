// SPDX-License-Identifier: Apache-2.0
//! Opt-in, in-memory Pod observations from the same trusted issuer as
//! [EntityHistory](crate::series::entity::EntityHistory). No WAL or catalog format.
//!
//! Read completion orders observations. It is neither an object modification
//! time nor a guarantee of presence. Only a matching adjacent read of the
//! entire path can certify a placement, and only between the two reads.

use crate::series::entity::{EntityError, EntityScope, PodPlacement};
use crate::{ScopeId, TimeRange};
use std::mem::size_of;

type Result<T> = std::result::Result<T, EntityError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PodAttributes<T> {
    pub pod: T,
    pub instance: T,
    pub node_uid: T,
    pub replica_set_uid: T,
    pub deployment_uid: T,
    pub phase: Option<T>,
}

/// Opaque and local to each corresponding object UID. Compare only for equality.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PathVersions<T> {
    pub pod: T,
    pub node: T,
    pub replica_set: T,
    pub deployment: T,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PodVersion<'a> {
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    pub attributes: PodAttributes<&'a str>,
    pub versions: PathVersions<&'a str>,
    /// Position after sorting and deduplicating the capture, counting empty reads.
    pub snapshot: usize,
    /// Inclusive request and response bounds of the read, in milliseconds.
    pub read: TimeRange,
    /// Exclusive next request boundary. None means observation only, never infinity.
    pub valid_until_ms: Option<i64>,
}

impl<'a> PodVersion<'a> {
    pub fn placement(self) -> Option<PodPlacement<'a>> {
        let end = self.valid_until_ms?;
        Some(PodPlacement {
            owner: self.owner,
            pod_uid: self.pod_uid,
            pod: self.attributes.pod,
            instance: self.attributes.instance,
            node_uid: self.attributes.node_uid,
            replica_set_uid: self.attributes.replica_set_uid,
            deployment_uid: self.attributes.deployment_uid,
            from_ms: self.read.max_ts,
            until_ms: Some(end),
        })
    }

    fn words(self) -> impl Iterator<Item = &'a str> {
        let a = self.attributes;
        let v = self.versions;
        [
            self.pod_uid,
            a.pod,
            a.instance,
            a.node_uid,
            a.replica_set_uid,
            a.deployment_uid,
            v.pod,
            v.node,
            v.replica_set,
            v.deployment,
        ]
        .into_iter()
        .chain(a.phase)
    }

    fn charge_strings(self, remaining: &mut usize) -> Result<()> {
        for word in self
            .words()
            .chain(self.owner.cluster)
            .chain([self.owner.namespace])
        {
            charge(remaining, word.len())?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ChangeKind {
    /// Different projected fields on the same UID, excluding resourceVersions.
    Attributes,
    /// The same Pod name was observed with two different UIDs.
    PodNameReused,
    /// The same metrics socket was observed with two different UIDs.
    InstanceReused,
}

/// Difference between two observations of a UID or an alias, indexed at
/// after.read.max_ts for both affected UIDs. Neither an inferred Kubernetes
/// event time nor an assertion that these were the only occupants or changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PodChange<'a> {
    pub kind: ChangeKind,
    pub before: PodVersion<'a>,
    pub after: PodVersion<'a>,
    /// At least one intervening snapshot had no observation for this key.
    pub skipped_snapshots: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct PodQuery<'a> {
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    /// Charge each result and its strings, even though the strings are borrowed.
    pub max_bytes: usize,
}

type Symbol = u32;

struct Row {
    uid: Symbol,
    attributes: PodAttributes<Symbol>,
    versions: PathVersions<Symbol>,
    snapshot: usize,
    read: TimeRange,
    until: Option<i64>,
}

struct Change {
    uid: Symbol,
    before: usize,
    after: usize,
    kind: ChangeKind,
}

/// Immutable, issuer-local index. Rows and change references are both
/// ordered by (UID, response time), so bounded reads never scan other UIDs.
pub struct PodHistory {
    scope: ScopeId,
    cluster: Option<Symbol>,
    namespace: Symbol,
    words: Vec<Box<str>>,
    rows: Vec<Row>,
    changes: Vec<Change>,
}

fn charge(remaining: &mut usize, bytes: usize) -> Result<()> {
    *remaining = remaining.checked_sub(bytes).ok_or(EntityError::Budget)?;
    Ok(())
}

fn reserve<T>(remaining: &mut usize, count: usize) -> Result<Vec<T>> {
    charge(
        remaining,
        count
            .checked_mul(size_of::<T>())
            .ok_or(EntityError::Budget)?,
    )?;
    let mut items = Vec::new();
    items
        .try_reserve_exact(count)
        .map_err(|_| EntityError::Budget)?;
    Ok(items)
}

fn symbol(words: &[Box<str>], word: &str) -> Option<Symbol> {
    words
        .binary_search_by(|s| s.as_ref().cmp(word))
        .ok()
        .map(|id| id as Symbol)
}

impl PodHistory {
    /// Input must be from a validated capture in snapshot order. The importer
    /// certifies all controller/binding edges and supplies exactly the same
    /// intervals to EntityHistory. Recheck each claimed interval against its
    /// right witness here. Charge temporary indexes and retained data together.
    pub fn build(
        owner: EntityScope<'_>,
        input: &[PodVersion<'_>],
        mut max_bytes: usize,
    ) -> Result<Self> {
        // Eleven projected strings per Pod at most, plus the issuer.
        let count = input
            .len()
            .checked_mul(11)
            .and_then(|n| n.checked_add(2))
            .filter(|&n| n <= u32::MAX as usize)
            .ok_or(EntityError::Budget)?;
        let mut keys = reserve(&mut max_bytes, count)?;
        keys.push(owner.namespace);
        keys.extend(owner.cluster);
        let mut previous: Option<&PodVersion<'_>> = None;
        for item in input {
            if item.owner != owner {
                return Err(EntityError::ScopeMismatch);
            }
            if item.read.min_ts > item.read.max_ts
                || item
                    .valid_until_ms
                    .is_some_and(|end| end <= item.read.max_ts)
            {
                return Err(EntityError::InvalidInput);
            }
            if let Some(prev) = previous {
                if item.snapshot < prev.snapshot
                    || (item.snapshot == prev.snapshot && item.read != prev.read)
                    || (item.snapshot > prev.snapshot && item.read.min_ts <= prev.read.max_ts)
                {
                    return Err(EntityError::AmbiguousHistory);
                }
            }
            previous = Some(item);
            keys.extend(item.words());
        }
        keys.sort_unstable();
        keys.dedup();
        let mut words = reserve(&mut max_bytes, keys.len())?;
        for key in keys {
            if key.is_empty() {
                return Err(EntityError::InvalidInput);
            }
            charge(&mut max_bytes, key.len())?;
            words.push(Box::<str>::from(key));
        }
        let intern = |s: &str| symbol(&words, s).ok_or(EntityError::InvalidInput);
        let cluster = owner.cluster.map(intern).transpose()?;
        let namespace = intern(owner.namespace)?;
        let mut rows = reserve(&mut max_bytes, input.len())?;
        for item in input {
            let a = item.attributes;
            let v = item.versions;
            rows.push(Row {
                uid: intern(item.pod_uid)?,
                attributes: PodAttributes {
                    pod: intern(a.pod)?,
                    instance: intern(a.instance)?,
                    node_uid: intern(a.node_uid)?,
                    replica_set_uid: intern(a.replica_set_uid)?,
                    deployment_uid: intern(a.deployment_uid)?,
                    phase: a.phase.map(intern).transpose()?,
                },
                versions: PathVersions {
                    pod: intern(v.pod)?,
                    node: intern(v.node)?,
                    replica_set: intern(v.replica_set)?,
                    deployment: intern(v.deployment)?,
                },
                snapshot: item.snapshot,
                read: item.read,
                until: item.valid_until_ms,
            });
        }
        rows.sort_unstable_by_key(|r| (r.uid, r.read.max_ts));
        let changes = index_changes(&rows, &mut max_bytes)?;
        Ok(Self {
            scope: owner.scope,
            cluster,
            namespace,
            words,
            rows,
            changes,
        })
    }

    fn text(&self, id: Symbol) -> &str {
        &self.words[id as usize]
    }

    fn owner(&self) -> EntityScope<'_> {
        EntityScope {
            scope: self.scope,
            cluster: self.cluster.map(|id| self.text(id)),
            namespace: self.text(self.namespace),
        }
    }

    fn version(&self, row: &Row) -> PodVersion<'_> {
        let a = row.attributes;
        let v = row.versions;
        PodVersion {
            owner: self.owner(),
            pod_uid: self.text(row.uid),
            attributes: PodAttributes {
                pod: self.text(a.pod),
                instance: self.text(a.instance),
                node_uid: self.text(a.node_uid),
                replica_set_uid: self.text(a.replica_set_uid),
                deployment_uid: self.text(a.deployment_uid),
                phase: a.phase.map(|id| self.text(id)),
            },
            versions: PathVersions {
                pod: self.text(v.pod),
                node: self.text(v.node),
                replica_set: self.text(v.replica_set),
                deployment: self.text(v.deployment),
            },
            snapshot: row.snapshot,
            read: row.read,
            valid_until_ms: row.until,
        }
    }
}

fn index_changes(rows: &[Row], remaining: &mut usize) -> Result<Vec<Change>> {
    let mut order = reserve(remaining, rows.len())?;
    order.extend(0..rows.len());
    // Most reads can reaffirm an unchanged version. Charge only allocated
    // change slots, including spare capacity, instead of five slots per read.
    let mut changes = Vec::new();
    let mut record = |change: Change| -> Result<()> {
        if changes.len() == changes.capacity() {
            let available = *remaining / size_of::<Change>();
            let grow = changes.len().max(1).min(available);
            if grow == 0 {
                return Err(EntityError::Budget);
            }
            *remaining -= grow * size_of::<Change>();
            changes
                .try_reserve_exact(grow)
                .map_err(|_| EntityError::Budget)?;
        }
        changes.push(change);
        Ok(())
    };
    for (before, a) in rows.iter().enumerate() {
        let Some(b) = rows.get(before + 1).filter(|b| a.uid == b.uid) else {
            if a.until.is_some() {
                return Err(EntityError::InvalidInput);
            }
            continue;
        };
        if a.snapshot == b.snapshot || a.attributes.pod != b.attributes.pod {
            return Err(EntityError::AmbiguousHistory);
        }
        if let Some(end) = a.until {
            if a.snapshot.checked_add(1) != Some(b.snapshot)
                || end != b.read.min_ts
                || a.attributes != b.attributes
                || a.versions != b.versions
            {
                return Err(EntityError::InvalidInput);
            }
        }
        if a.attributes != b.attributes {
            record(Change {
                uid: a.uid,
                before,
                after: before + 1,
                kind: ChangeKind::Attributes,
            })?;
        }
    }
    for kind in [ChangeKind::PodNameReused, ChangeKind::InstanceReused] {
        let alias = |i: usize| {
            let a = rows[i].attributes;
            if kind == ChangeKind::PodNameReused {
                a.pod
            } else {
                a.instance
            }
        };
        order.sort_unstable_by_key(|&i| (alias(i), rows[i].read.max_ts));
        for pair in order.windows(2) {
            let (before, after) = (pair[0], pair[1]);
            if alias(before) != alias(after) {
                continue;
            }
            let (a, b) = (&rows[before], &rows[after]);
            if a.snapshot == b.snapshot {
                return Err(EntityError::AmbiguousHistory);
            }
            if a.uid != b.uid {
                for uid in [a.uid, b.uid] {
                    record(Change {
                        uid,
                        before,
                        after,
                        kind,
                    })?;
                }
            }
        }
    }
    changes.sort_unstable_by_key(|c| (c.uid, rows[c.after].read.max_ts, c.kind, c.before, c.after));
    Ok(changes)
}

fn slice_by_time<T>(
    items: &[T],
    uid: Symbol,
    window: TimeRange,
    key: impl Fn(&T) -> (Symbol, i64),
) -> Result<&[T]> {
    if window.min_ts > window.max_ts {
        return Err(EntityError::InvalidInput);
    }
    let start = items.partition_point(|item| key(item) < (uid, window.min_ts));
    let end = items.partition_point(|item| key(item) <= (uid, window.max_ts));
    Ok(&items[start..end])
}

impl PodHistory {
    fn check(&self, query: PodQuery<'_>) -> Result<Symbol> {
        if query.owner != self.owner() {
            return Err(EntityError::ScopeMismatch);
        }
        if query.pod_uid.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        if query.max_bytes == 0 {
            return Err(EntityError::Budget);
        }
        // The build size limit leaves u32::MAX unused.
        Ok(symbol(&self.words, query.pod_uid).unwrap_or(Symbol::MAX))
    }

    /// Only a proven `[response, next request)` interval can answer this.
    /// A miss means unknown, including at the response of an unpaired read.
    pub fn at(&self, query: PodQuery<'_>, at_ms: i64) -> Result<Option<PodVersion<'_>>> {
        let uid = self.check(query)?;
        let end = self
            .rows
            .partition_point(|r| (r.uid, r.read.max_ts) <= (uid, at_ms));
        let Some(row) = self.rows[..end].last() else {
            return Ok(None);
        };
        if row.uid != uid || row.until.is_none_or(|until| at_ms >= until) {
            return Ok(None);
        }
        let mut remaining = query.max_bytes;
        charge(&mut remaining, size_of::<PodVersion<'_>>())?;
        let version = self.version(row);
        version.charge_strings(&mut remaining)?;
        Ok(Some(version))
    }

    /// Reads completed inside the inclusive window, including observations
    /// without a certified interval. Repeated reads of one version are evidence.
    pub fn observations(
        &self,
        query: PodQuery<'_>,
        window: TimeRange,
    ) -> Result<Vec<PodVersion<'_>>> {
        let uid = self.check(query)?;
        let rows = slice_by_time(&self.rows, uid, window, |r| (r.uid, r.read.max_ts))?;
        let mut remaining = query.max_bytes;
        let mut result = reserve(&mut remaining, rows.len())?;
        for row in rows {
            let version = self.version(row);
            version.charge_strings(&mut remaining)?;
            result.push(version);
        }
        Ok(result)
    }

    /// Filter by the later observation's completion time, including the
    /// earlier evidence even when it predates the requested window.
    pub fn changes(&self, query: PodQuery<'_>, window: TimeRange) -> Result<Vec<PodChange<'_>>> {
        let uid = self.check(query)?;
        let changes = slice_by_time(&self.changes, uid, window, |c| {
            (c.uid, self.rows[c.after].read.max_ts)
        })?;
        let mut remaining = query.max_bytes;
        let mut result = reserve(&mut remaining, changes.len())?;
        for change in changes {
            let before = self.version(&self.rows[change.before]);
            let after = self.version(&self.rows[change.after]);
            before.charge_strings(&mut remaining)?;
            after.charge_strings(&mut remaining)?;
            result.push(PodChange {
                kind: change.kind,
                before,
                after,
                skipped_snapshots: before.snapshot.checked_add(1) != Some(after.snapshot),
            });
        }
        Ok(result)
    }
}
