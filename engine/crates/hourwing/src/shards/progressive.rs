use super::*;
use crate::replica::local::{member_coverage, receipt_digest};
use hourwing_engine::store::SuccessorBinding;
use std::cmp::Reverse;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;

pub const MAX_REPAIR_BYTES: u64 = 256 << 20;

/// An authenticated inherited part missing from the selected shard replica.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct ReadGap {
    pub shard: usize,
    pub seq: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub size_bytes: u64,
}

impl ReadGap {
    fn index(gaps: &mut Vec<Self>) {
        gaps.sort_unstable_by_key(|gap| (gap.shard, gap.min_time, Reverse(gap.max_time)));
        let mut farthest = None;
        gaps.retain(|gap| {
            if farthest.is_some_and(|(shard, end)| shard == gap.shard && end >= gap.max_time) {
                return false;
            }
            farthest = Some((gap.shard, gap.max_time));
            true
        });
    }

    /// Test an inclusive window against the index captured by `with_query_coverage`.
    pub fn check(gaps: &[Self], window: &RangeInclusive<i64>) -> Result<(), Error> {
        let split = gaps.partition_point(|gap| gap.shard == 0);
        for shard_gaps in [&gaps[..split], &gaps[split..]] {
            let first = shard_gaps.partition_point(|gap| gap.max_time < *window.start());
            if let Some(gap) = shard_gaps
                .get(first)
                .filter(|gap| !window.is_empty() && gap.min_time <= *window.end())
            {
                return Err(Error::CoverageGap {
                    shard: gap.shard,
                    first_ms: gap.min_time.max(*window.start()),
                    last_ms: gap.max_time.min(*window.end()),
                });
            }
        }
        Ok(())
    }
}

impl Coverage {
    pub(super) fn check_committed(&self) -> Result<(), Error> {
        if self.poisoned || self.control.pending.is_some() {
            return Err(unavailable(
                "shard coverage unavailable while a request needs recovery",
            ));
        }
        Ok(())
    }
}

// Only loss of access to the whole configured member is an availability issue.
// Once its directory is reachable, any failure opening or validating it is
// evidence of an unproven cut and must not select the other member.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct MemberDirectory {
    dev: u64,
    ino: u64,
}

fn probe_member(
    root: &Path,
    successor: &layout::Successor,
    role: ReplicaRole,
) -> Result<MemberDirectory, (bool, Error)> {
    let path = successor_path(root, successor.install.stream as usize, role);
    let path_error = |e: std::io::Error| {
        let offline = matches!(e.kind(), ErrorKind::NotFound | ErrorKind::PermissionDenied)
            || matches!(
                e.raw_os_error(),
                Some(libc::EIO | libc::ENODEV | libc::ESTALE)
            );
        (
            offline,
            Error::io(format!("access shard {} member", role_name(role)), e),
        )
    };
    let info = fs::symlink_metadata(&path).map_err(path_error)?;
    if !info.is_dir() || path.canonicalize().map_err(path_error)? != path {
        return Err((
            false,
            Error::corrupt("expected a fixed shard successor directory"),
        ));
    }
    Ok(MemberDirectory {
        dev: info.dev(),
        ino: info.ino(),
    })
}

pub(super) fn check_member_directory(
    root: &Path,
    successor: &layout::Successor,
    role: ReplicaRole,
    expected: MemberDirectory,
) -> Result<(), (bool, Error)> {
    if probe_member(root, successor, role)? != expected {
        return Err((
            false,
            unavailable("successor member directory changed; reopen to verify it"),
        ));
    }
    Ok(())
}

fn role_name(role: ReplicaRole) -> &'static str {
    match role {
        ReplicaRole::Primary => "primary",
        ReplicaRole::Secondary => "secondary",
    }
}

fn enrollment(successor: &layout::Successor, role: ReplicaRole) -> u64 {
    match role {
        ReplicaRole::Primary => successor.install.primary.store_id,
        ReplicaRole::Secondary => successor.install.secondary.store_id,
    }
}

pub(super) fn validate_binding(
    store: &Disk,
    successor: &layout::Successor,
    role: ReplicaRole,
) -> Result<(), Error> {
    // The expected immutable binding is also checked by the role-specific Store open.
    store.check_replica_enrollment(successor.install.enrollment(role))?;
    store.check_stream_epoch(successor.install.stream, successor.install.epoch)?;
    if store.store_id() != enrollment(successor, role)
        || store.successor_seed_cut() != Some(successor.cut)
    {
        return Err(Error::corrupt(
            "shard successor identity or seed cut disagrees with the proposal",
        ));
    }
    Ok(())
}

fn anchor(successor: &layout::Successor, control: Control) -> Result<Option<Fingerprint>, Error> {
    successor.local_anchor(control.committed[successor.install.stream as usize])
}

fn verify_receipts(
    successor: &layout::Successor,
    control: Control,
    digest: Fingerprint,
) -> Result<(), Error> {
    let shard = successor.install.stream as usize;
    let expected = match control.proofs[shard] {
        Some(proof) => proof.receipts,
        None if anchor(successor, control)?.is_none() => receipt_digest(&[]),
        None => {
            return Err(Error::corrupt(
                "missing progressive committed receipt prefix",
            ))
        }
    };
    if digest != expected {
        return Err(Error::corrupt(
            "local receipt prefix disagrees with committed shard coverage",
        ));
    }
    Ok(())
}

fn validate_solo(
    disk: &Disk,
    successor: &layout::Successor,
    role: ReplicaRole,
    control: Control,
) -> Result<(), Error> {
    debug_assert!(control.pending.is_none());
    validate_binding(disk, successor, role)?;
    let (receipts, _) = member_coverage(
        disk,
        successor.install,
        anchor(successor, control)?,
        None,
        Some(&successor.covered),
        true,
    )?;
    verify_receipts(successor, control, receipt_digest(&receipts))?;
    metadata::validate_member(successor.install.stream as usize, disk, control)
}

fn validate_pair_cut(
    pair: &LocalPair,
    successor: &layout::Successor,
    control: Control,
) -> Result<Fingerprint, Error> {
    validate_binding(&pair.primary, successor, ReplicaRole::Primary)?;
    validate_binding(&pair.secondary, successor, ReplicaRole::Secondary)?;
    let retry = control
        .pending
        .filter(|digest| !successor.covered.contains(digest));
    let receipts = pair.validate_coverage(
        anchor(successor, control)?,
        retry,
        Some(&successor.covered),
        true,
    )?;
    metadata::validate_successor(successor.install.stream as usize, pair, control)?;
    Ok(receipts)
}

pub(super) fn prove_pair(
    pair: &LocalPair,
    successor: &layout::Successor,
    control: Control,
) -> Result<CommittedProof, Error> {
    let receipts = validate_pair_cut(pair, successor, control)?;
    let metadata = metadata::fingerprint(&*pair.primary.metric_metadata()?);
    Ok(CommittedProof { receipts, metadata })
}

pub(super) fn validate_pair(
    pair: &LocalPair,
    successor: &layout::Successor,
    control: Control,
) -> Result<(), Error> {
    let receipts = validate_pair_cut(pair, successor, control)?;
    verify_receipts(successor, control, receipts)?;
    let shard = successor.install.stream as usize;
    if control.pending.is_none() {
        metadata::validate_member(shard, &pair.primary, control)?;
    } else {
        // A pending request may already have extended either catalog. Check
        // every copy still at the committed size before letting that retry run.
        for disk in [&pair.primary, &pair.secondary] {
            if disk.metric_metadata()?.bytes() == control.metadata_bytes[shard] {
                metadata::validate_member(shard, disk, control)?;
            }
        }
    }
    Ok(())
}

pub(super) fn open_members(
    root: &Path,
    successor: &layout::Successor,
    control: Control,
) -> Members {
    let open = |role| {
        let directory = probe_member(root, successor, role)?;
        let disk = open_successor_disk(root, successor, role, StoreConfig::default())
            .map_err(|error| (false, error))?;
        check_member_directory(root, successor, role, directory)?;
        Ok((disk, directory))
    };
    let install = successor.install;
    let ((disk, directory), role, offline) =
        match (open(ReplicaRole::Primary), open(ReplicaRole::Secondary)) {
            (Ok((primary, b)), Ok((secondary, c))) => {
                let pair = LocalPair {
                    install,
                    primary,
                    secondary,
                };
                return match validate_pair(&pair, successor, control) {
                    Ok(()) => Members::ProgressivePair {
                        pair,
                        directories: [b, c],
                    },
                    Err(error) => Members::Rejected(error),
                };
            }
            (Ok(disk), Err((true, offline))) => (disk, ReplicaRole::Primary, offline),
            (Err((true, offline)), Ok(disk)) => (disk, ReplicaRole::Secondary, offline),
            (Err((false, error)), _) | (_, Err((false, error))) | (Err((true, error)), _) => {
                return Members::Rejected(error);
            }
        };
    if control.pending.is_none() {
        if let Err(error) = validate_solo(&disk, successor, role, control) {
            return Members::Rejected(error);
        }
    }
    Members::Solo {
        disk,
        role,
        directory,
        offline,
    }
}

impl ShardSet {
    pub(super) fn progressive_successor(&self, shard: usize) -> Option<&layout::Successor> {
        self.layout.successors[shard]
            .as_ref()
            .filter(|successor| successor.progressive)
    }

    pub fn read_gaps(shard: usize, store: &Disk) -> Vec<ReadGap> {
        store
            .missing_history()
            .into_iter()
            .map(|part| ReadGap {
                shard,
                seq: part.seq,
                min_time: part.min_time,
                max_time: part.max_time,
                size_bytes: store
                    .history_part_size(part.seq)
                    .expect("missing part belongs to its seed"),
            })
            .collect()
    }

    pub fn check_read_windows(
        gaps: &[ReadGap],
        windows: &[RangeInclusive<i64>],
    ) -> Result<(), Error> {
        let mut index = gaps.to_vec();
        ReadGap::index(&mut index);
        for window in windows {
            ReadGap::check(&index, window)?;
        }
        Ok(())
    }

    fn progressive_members(
        &self,
        shard: usize,
        successor: &layout::Successor,
        control: Control,
    ) -> Result<[Option<&Disk>; 2], Error> {
        let members = match &self.members[shard] {
            Members::ProgressivePair {
                pair,
                directories: [b, c],
            } => {
                let available = |role, disk, directory| match check_member_directory(
                    &self.root, successor, role, directory,
                ) {
                    Ok(()) => Ok(Some(disk)),
                    Err((true, _)) => Ok(None),
                    Err((false, error)) => Err(error),
                };
                let primary = available(ReplicaRole::Primary, &pair.primary, *b)?;
                let secondary = available(ReplicaRole::Secondary, &pair.secondary, *c)?;
                if primary.is_some() && secondary.is_some() {
                    validate_pair(pair, successor, control)?;
                    return Ok([primary, secondary]);
                }
                [primary, secondary]
            }
            Members::Solo {
                disk,
                role,
                directory,
                ..
            } => {
                let (mine, other) = match role {
                    ReplicaRole::Primary => (0, ReplicaRole::Secondary),
                    ReplicaRole::Secondary => (1, ReplicaRole::Primary),
                };
                match probe_member(&self.root, successor, other) {
                    Err((true, _)) => {}
                    Err((false, error)) => return Err(error),
                    Ok(_) => {
                        return Err(unavailable(
                            "successor member returned; reopen to verify the pair",
                        ))
                    }
                }
                check_member_directory(&self.root, successor, *role, *directory)
                    .map_err(|(_, error)| error)?;
                let mut result = [None, None];
                result[mine] = Some(disk);
                result
            }
            Members::Rejected(error) => return Err(error.clone()),
            Members::LegacyPair(_) => unreachable!("progressive successor has legacy members"),
        };
        for (role, disk) in [ReplicaRole::Primary, ReplicaRole::Secondary]
            .into_iter()
            .zip(members)
        {
            if let Some(disk) = disk {
                validate_solo(disk, successor, role, control)?;
            }
        }
        Ok(members)
    }

    pub(super) fn select_read_store(
        &self,
        shard: usize,
        windows: &[RangeInclusive<i64>],
        control: Control,
    ) -> Result<&Disk, Error> {
        let Some(successor) = self.progressive_successor(shard) else {
            return Ok(&self.available_pair(shard)?.primary);
        };
        let [primary, secondary] = self
            .progressive_members(shard, successor, control)
            .map_err(|error| unavailable(format!("shard {shard} unavailable: {error}")))?;
        if let Some(primary) = primary {
            return Ok(primary);
        }
        let secondary = secondary
            .ok_or_else(|| unavailable(format!("shard {shard} has no readable replica")))?;
        if !windows.is_empty() {
            Self::check_read_windows(&Self::read_gaps(shard, secondary), windows)?;
        }
        Ok(secondary)
    }

    /// Select one Store per shard under the same committed root cut.
    ///
    /// Windows are independent and inclusive, in milliseconds. An empty slice
    /// still checks the root cut and replica proof. Capture views inside the closure.
    pub fn with_read_windows<T, E>(
        &self,
        windows: &[RangeInclusive<i64>],
        read: impl FnOnce([&Disk; 2]) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        coverage.check_committed()?;
        read([
            self.select_read_store(0, windows, coverage.control)?,
            self.select_read_store(1, windows, coverage.control)?,
        ])
    }

    /// Pin sources and an indexed copy of their gaps for a query with deferred window checks.
    pub fn with_query_coverage<T, E>(
        &self,
        read: impl FnOnce([&Disk; 2], Vec<ReadGap>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        self.with_read_windows(&[], |stores| {
            let mut gaps = Self::read_gaps(0, stores[0]);
            gaps.extend(Self::read_gaps(1, stores[1]));
            ReadGap::index(&mut gaps);
            read(stores, gaps)
        })
    }

    /// Read-only operator status, including blocked root cuts and per-member gaps.
    pub fn coverage_status(&self) -> Result<Value, Error> {
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        let mut shards = Vec::with_capacity(2);
        for (shard, members) in self.members.iter().enumerate() {
            let successor = self.layout.successors[shard].as_ref();
            let install =
                successor.map_or_else(|| installation(shard, self.layout.ids), |s| s.install);
            let progressive = successor.is_some_and(|s| s.progressive);
            let replicas = [ReplicaRole::Primary, ReplicaRole::Secondary].map(|role| {
                let store_id = match role {
                    ReplicaRole::Primary => install.primary.store_id,
                    ReplicaRole::Secondary => install.secondary.store_id,
                };
                let disk = (|| {
                    let disk = match members {
                        Members::LegacyPair(pair) => match role {
                            ReplicaRole::Primary => &pair.primary,
                            ReplicaRole::Secondary => &pair.secondary,
                        },
                        Members::ProgressivePair { pair, directories } => {
                            let (disk, directory) = match role {
                                ReplicaRole::Primary => (&pair.primary, directories[0]),
                                ReplicaRole::Secondary => (&pair.secondary, directories[1]),
                            };
                            check_member_directory(&self.root, successor.unwrap(), role, directory)
                                .map_err(|(_, error)| error)?;
                            disk
                        }
                        Members::Solo {
                            disk,
                            role: active,
                            directory,
                            ..
                        } if role == *active => {
                            check_member_directory(
                                &self.root,
                                successor.unwrap(),
                                role,
                                *directory,
                            )
                            .map_err(|(_, error)| error)?;
                            disk
                        }
                        Members::Solo { offline, .. } | Members::Rejected(offline) => {
                            return Err(offline.clone());
                        }
                    };
                    disk.check_stream_epoch(install.stream, install.epoch)?;
                    Ok(disk)
                })();
                match disk {
                    Ok(disk) => json!({
                        "role": role_name(role), "store_id": store_id, "available": true,
                        "missing_history": Self::read_gaps(shard, disk),
                    }),
                    Err(error) => json!({
                        "role": role_name(role), "store_id": store_id, "available": false,
                        "missing_history": null, "error": error.to_string(),
                    }),
                }
            });
            let read_error = coverage
                .check_committed()
                .and_then(|()| {
                    self.select_read_store(shard, &[i64::MIN..=i64::MAX], coverage.control)
                        .map(|_| ())
                })
                .err()
                .map(|error| error.to_string());
            shards.push(json!({
                "shard": shard, "epoch": install.epoch, "progressive": progressive,
                "readable": read_error.is_none(), "read_error": read_error,
                "replicas": replicas,
            }));
        }
        Ok(json!({
            "pending": coverage.control.pending.is_some(), "poisoned": coverage.poisoned,
            "shards": shards,
        }))
    }

    fn repair_target(
        &self,
        shard: usize,
        seq: u64,
        binding: SuccessorBinding,
        control: Control,
    ) -> Result<(&Disk, usize), Error> {
        if shard >= self.members.len() {
            return Err(Error::invalid("expected shard 0 or 1"));
        }
        let successor = self
            .progressive_successor(shard)
            .ok_or_else(|| Error::invalid("shard has no active progressive successor"))?;
        if binding != successor.binding {
            return Err(Error::invalid(
                "repair seed or configuration does not match the active successor",
            ));
        }
        let [_, secondary] = self
            .progressive_members(shard, successor, control)
            .map_err(|error| unavailable(format!("shard {shard} unavailable: {error}")))?;
        let disk =
            secondary.ok_or_else(|| unavailable(format!("shard {shard} secondary unavailable")))?;
        let size = disk
            .history_part_size(seq)
            .filter(|size| (1..=MAX_REPAIR_BYTES).contains(size))
            .ok_or_else(|| Error::invalid("sequence is not an authenticated seed part"))?
            as usize;
        if disk.missing_history().iter().any(|part| part.seq == seq) {
            check_repair_space(
                &successor_path(&self.root, shard, ReplicaRole::Secondary).join("data"),
                size,
            )?;
        }
        Ok((disk, size))
    }

    /// Check the target before admitting an upload. An already repaired part
    /// still returns its authenticated size so the upload can be verified.
    pub fn history_repair_size(
        &self,
        shard: usize,
        seq: u64,
        binding: SuccessorBinding,
    ) -> Result<usize, Error> {
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        coverage.check_committed()?;
        self.repair_target(shard, seq, binding, coverage.control)
            .map(|(_, size)| size)
    }

    /// Recheck the committed target around the engine's atomic history publication.
    pub fn repair_history_part(
        &self,
        shard: usize,
        seq: u64,
        binding: SuccessorBinding,
        bytes: Vec<u8>,
    ) -> Result<bool, Error> {
        let (disk, size) = {
            let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
            coverage.check_committed()?;
            self.repair_target(shard, seq, binding, coverage.control)?
        };
        if bytes.len() != size {
            return Err(Error::invalid("repair part size differs from seed"));
        }
        // The seed is immutable and the engine publishes the part and its gap
        // as one snapshot. New ingress and reads can advance during repair I/O.
        let installed = disk.repair_history_part(seq, bytes)?;
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        coverage.check_committed()?;
        self.repair_target(shard, seq, binding, coverage.control)?;
        Ok(installed)
    }
}

fn check_repair_space(path: &Path, size: usize) -> Result<(), Error> {
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| Error::corrupt("invalid successor path"))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: statvfs writes a statvfs struct on success and the path is NUL-terminated.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(Error::io(
            "check repair capacity",
            std::io::Error::last_os_error(),
        ));
    }
    let stats = unsafe { stats.assume_init() };
    let free = u128::from(stats.f_bavail) * u128::from(stats.f_frsize);
    if free < size as u128 {
        return Err(unavailable("insufficient disk space for history repair"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexed_gaps_keep_inclusive_extremes_and_independent_windows() {
        let gap = |shard, min_time, max_time| ReadGap {
            shard,
            seq: 1,
            min_time,
            max_time,
            size_bytes: 1,
        };
        let mut gaps = vec![
            gap(1, i64::MAX, i64::MAX),
            gap(0, 22, 24),
            gap(0, 10, 20),
            gap(0, i64::MIN, i64::MIN),
            gap(0, 12, 13),
            gap(0, 15, 23),
        ];
        assert!(ShardSet::check_read_windows(&gaps, &[5..=9, 25..=35]).is_ok());
        ReadGap::index(&mut gaps);
        assert_eq!(gaps.len(), 5);
        let error = ReadGap::check(&gaps, &(19..=21)).unwrap_err().to_string();
        assert!(error.contains("shard 0 missing history at 19..=20"));
        assert!(ReadGap::check(&gaps, &(24..=24)).is_err());
        assert!(ReadGap::check(&gaps, &(i64::MIN..=i64::MIN)).is_err());
        assert!(ReadGap::check(&gaps, &(i64::MAX..=i64::MAX))
            .unwrap_err()
            .to_string()
            .contains("shard 1"));
    }
}
