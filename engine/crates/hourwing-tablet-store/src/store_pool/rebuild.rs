// SPDX-License-Identifier: Apache-2.0
//! Whole-tablet handoff between the two nodes named by a control-plane epoch transition.

use super::*;
use crate::codec::{decode_timed_sample, encode_timed_sample};
use crate::manifest::{
    decode_coverage_manifest, decode_fence_state, encode_coverage_manifest, encode_fence_state,
};
use crate::wal::{decode_portable_entries, encode_portable_entries};
use hourwing_encoding::varint::{put_uvarint, Reader};
use hourwing_tablet_contract::fence::RebuildInstallReceipt;
use hourwing_tablet_contract::format::protocol_digest;
use hourwing_tablet_contract::ids::MAX_LOCAL_SERIES_ID;

const MAGIC: &[u8; 8] = b"HWRBLD01";
const DIGEST_TAG: &[u8] = b"tablet-rebuild-v1";

fn check_full_coverage(coverage: &CoverageManifest, cut: TabletSeq) -> Result<()> {
    if coverage.committed_seq != cut || !coverage.is_fully_caught_up() {
        return Err(ContractError::InvalidArgument(
            "incomplete tablet rebuild coverage",
        ));
    }
    if cut != TabletSeq::ZERO {
        coverage.ensure_slice_exportable(
            SeqRange::new(TabletSeq::FIRST, cut)?,
            TimeRange::inclusive(i64::MIN, i64::MAX)?,
        )?;
    }
    Ok(())
}

fn check_source(fence: &TabletFenceState, tablet_id: TabletId, epoch: Epoch) -> Result<()> {
    if fence.tablet_id != tablet_id
        || fence.role != TabletRole::Primary
        || fence.installed_epoch != epoch
        || fence.fenced_epoch != epoch
        || fence.donor_clamp.is_some()
        || fence.committed_seq != fence.durable_seq
        || fence.lineage.durable_seq() != fence.durable_seq
    {
        return Err(ContractError::InvalidArgument(
            "rebuild needs authoritative primary at committed cut",
        ));
    }
    Ok(())
}

fn encode_row(out: &mut Vec<u8>, scope: ScopeId, sample: &TimedSample) {
    put_uvarint(out, u64::from(scope.0));
    encode_timed_sample(out, sample);
}

fn export_pages(
    out: &mut Vec<u8>,
    scope: ScopeId,
    expected_rows: u64,
    pages: impl Iterator<Item = Result<Vec<TimedSample>>>,
) -> Result<()> {
    let mut count = 0;
    for page in pages {
        let samples = page?;
        count += samples.len() as u64;
        for sample in samples {
            encode_row(out, scope, &sample);
        }
    }
    if count != expected_rows {
        return Err(ContractError::CorruptFormat(
            "rebuild part sample count mismatch",
        ));
    }
    Ok(())
}

fn read_row(r: &mut Reader<'_>) -> Result<(ScopeId, TimedSample)> {
    let scope = r
        .uvarint()
        .ok()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or(ContractError::CorruptFormat("invalid rebuild sample scope"))?;
    Ok((ScopeId(scope), decode_timed_sample(r)?))
}

// Check all rows before creating any files. Keep byte slices into the received message so
// the second pass only materializes enough decoded rows for one bounded part at a time.
fn validated_parts<'a>(
    bytes: &'a [u8],
    state: &DiskTabletState,
    watermark: ReadWatermark,
) -> Result<Vec<&'a [u8]>> {
    let mut parts = Vec::new();
    let mut r = Reader::new(bytes);
    let mut start = 0;
    let mut rows = 0;
    while !r.is_empty() {
        let (scope, sample) = read_row(&mut r)?;
        if !sample.origin.is_visible_at(watermark)
            || sample.origin.epoch == 0
            || sample.origin.tablet_seq == 0
        {
            return Err(ContractError::CorruptFormat(
                "sample outside rebuild prefix",
            ));
        }
        state
            .directory
            .verify_known_series(scope, sample.series_id)?;
        rows += 1;
        if r.is_empty() || rows >= 16_384 || r.pos() - start >= 4 << 20 {
            parts.push(&bytes[start..r.pos()]);
            start = r.pos();
            rows = 0;
        }
    }
    Ok(parts)
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Caller owns the Raft transition and has drained the old lease. Roll forward the
    /// survivor's durable prefix before another node can be enrolled at this epoch.
    pub fn promote_rebuild_primary(
        &mut self,
        tablet_id: TabletId,
        new_epoch: Epoch,
    ) -> Result<TabletSeq> {
        self.check_exclusive_storage()?;
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        state.fence.check_epoch(new_epoch)?;
        check_full_coverage(&state.coverage, state.fence.committed_seq)?;
        if state.fence.role == TabletRole::Secondary {
            return self.promote_to_primary(tablet_id, new_epoch);
        }
        if state.fence.role != TabletRole::Primary {
            return Err(ContractError::RoleMismatch {
                tablet_id,
                expected: "Primary|Secondary",
                actual: state.fence.role.as_str(),
            });
        }
        if state.fence.installed_epoch == new_epoch {
            check_source(&state.fence, tablet_id, new_epoch)?;
            return Ok(state.fence.committed_seq);
        }
        let mut tablets = self.tablets.clone();
        let state = tablets.get_mut(&tablet_id).expect("checked above");
        let previous = state.fence.committed_seq;
        let cut = state.fence.durable_seq;
        state.fence.advance_incumbent_epoch(new_epoch)?;
        Arc::make_mut(&mut state.coverage).advance_epoch(new_epoch)?;
        state.fence.advance_committed_seq(cut);
        state.sync_committed_coverage(previous, cut)?;
        self.publish_manifest_with_files(tablets, None, self.next_part_id, &[], &[], None)?;
        Ok(cut)
    }

    /// Export the complete durable directory, allocator high watermarks, lineage, active
    /// retry receipts and all retained sample versions (including RW2 start timestamps).
    /// The coordinator keeps this tablet quiescent until the replacement has acknowledged.
    pub fn export_rebuild_snapshot(&self, tablet_id: TabletId, epoch: Epoch) -> Result<Vec<u8>> {
        self.check_not_poisoned()?;
        if self.pending_tablets.contains_key(&tablet_id) {
            return Err(ContractError::InvalidArgument(
                "rebuild tablet has pending WAL",
            ));
        }
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        check_source(&state.fence, tablet_id, epoch)?;
        check_full_coverage(&state.coverage, state.fence.committed_seq)?;
        let mut out = MAGIC.to_vec();
        encode_fence_state(&mut out, &state.fence);
        encode_coverage_manifest(&mut out, &state.coverage);
        encode_portable_entries(
            &mut out,
            &state
                .retry_ledger
                .export_portable_entries(self.clock.now_millis()),
        );
        put_uvarint(&mut out, state.directory.len() as u64);
        for def in state.directory.all_defs() {
            def.encode(&mut out);
        }
        let mut scratch = Vec::new();
        for meta in state.l1_parts.values() {
            let path = self.root.join(l1_part_filename(meta.part_id));
            let file = self
                .fs
                .open(&path, Open::READ)
                .map_err(|e| ContractError::StorageIo(format!("read {}: {e}", path.display())))?;
            let reader = L1PartReader::open(file)?;
            if reader.meta() != meta {
                return Err(ContractError::CorruptFormat("rebuild L1 metadata mismatch"));
            }
            export_pages(
                &mut out,
                meta.scope_id,
                meta.sample_count,
                reader
                    .pages()
                    .iter()
                    .map(|page| reader.read_page(page, &mut scratch)),
            )?;
        }
        for meta in state.l0_parts.values() {
            let path = self.root.join(l0_part_filename(meta.part_id));
            let file = self
                .fs
                .open(&path, Open::READ)
                .map_err(|e| ContractError::StorageIo(format!("read {}: {e}", path.display())))?;
            let reader = L0PartReader::open(file)?;
            if reader.read_full_meta()? != *meta {
                return Err(ContractError::CorruptFormat("rebuild L0 metadata mismatch"));
            }
            for section in reader.section_summaries() {
                let index = reader.read_section_index(section.scope_id)?.ok_or(
                    ContractError::CorruptFormat("missing rebuild L0 section index"),
                )?;
                export_pages(
                    &mut out,
                    section.scope_id,
                    section.sample_count,
                    index
                        .pages
                        .iter()
                        .map(|page| reader.read_page(section, page, &mut scratch)),
                )?;
            }
        }
        for (scope, sample) in &state.staging_samples {
            encode_row(&mut out, *scope, sample);
        }
        let digest = protocol_digest(DIGEST_TAG, &out);
        out.extend_from_slice(&digest);
        Ok(out)
    }

    /// Recovery after a lost install response. Ordinary registration has no rebuild receipt.
    pub fn installed_rebuild_cut(&self, tablet_id: TabletId, epoch: Epoch) -> Option<TabletSeq> {
        if self.poisoned {
            return None;
        }
        let fence = &self.tablets.get(&tablet_id)?.fence;
        if fence.role != TabletRole::Secondary
            || fence.installed_epoch != epoch
            || fence.fenced_epoch != epoch
        {
            return None;
        }
        Some(fence.rebuild_install?.cut)
    }

    /// Install the entire replacement and its receipt in one manifest publication.
    /// A byte-identical replay may arrive after replication has already advanced.
    pub fn install_rebuild_snapshot(
        &mut self,
        tablet_id: TabletId,
        epoch: Epoch,
        bytes: &[u8],
    ) -> Result<TabletSeq> {
        self.check_exclusive_storage()?;
        let (body, checksum) = bytes
            .split_last_chunk::<32>()
            .ok_or(ContractError::CorruptFormat("truncated rebuild snapshot"))?;
        let sha256 = protocol_digest(DIGEST_TAG, body);
        if &sha256 != checksum || !body.starts_with(MAGIC) {
            return Err(ContractError::CorruptFormat(
                "invalid rebuild snapshot checksum or format",
            ));
        }
        let mut r = Reader::new(&body[MAGIC.len()..]);
        let mut fence = decode_fence_state(&mut r)?;
        check_source(&fence, tablet_id, epoch)?;
        let coverage = decode_coverage_manifest(&mut r)?;
        let cut = fence.committed_seq;
        let receipt = RebuildInstallReceipt { cut, sha256 };
        if coverage.tablet_id != tablet_id
            || coverage.epoch != epoch
            || coverage.slot_range != fence.slot_range
        {
            return Err(ContractError::CorruptFormat(
                "rebuild coverage coordinates mismatch",
            ));
        }
        check_full_coverage(&coverage, cut)?;
        if let Some(old) = self.tablets.get(&tablet_id) {
            old.fence.check_epoch(epoch)?;
            if old.scope_group != coverage.scope_group || old.fence.slot_range != fence.slot_range {
                return Err(ContractError::InvalidArgument(
                    "rebuild target coordinates mismatch",
                ));
            }
            if old.fence.installed_epoch >= epoch {
                if self.installed_rebuild_cut(tablet_id, epoch) == Some(cut)
                    && old.fence.rebuild_install == Some(receipt)
                {
                    return Ok(cut);
                }
                return Err(ContractError::StaleEpoch {
                    tablet_id,
                    request_epoch: epoch,
                    fenced_epoch: old.fence.fenced_epoch,
                });
            }
        }
        let reg = TabletRegistration::standard(
            coverage.scope_group,
            tablet_id,
            fence.slot_range,
            epoch,
            TabletRole::Secondary,
            coverage,
        );
        let mut state = self.new_registered_state(reg)?;
        fence.role = TabletRole::Secondary;
        fence.checkpoint_cut_seq = cut;
        fence.rebuild_install = Some(receipt);
        state.fence = fence;

        let wm = ReadWatermark::new(epoch, cut);
        let ledger = decode_portable_entries(&mut r)?;
        if ledger.iter().any(|e| {
            !e.receipt.epoch.is_nonzero()
                || e.receipt.epoch > epoch
                || e.receipt.tablet_seq == TabletSeq::ZERO
                || e.receipt.tablet_seq > cut
        }) {
            return Err(ContractError::CorruptFormat(
                "rebuild retry outside durable prefix",
            ));
        }
        Arc::make_mut(&mut state.retry_ledger)
            .install_portable_entries(&ledger, self.clock.now_millis())?;
        if state.retry_ledger.len() != ledger.len() {
            return Err(ContractError::InvalidArgument(
                "destination cannot retain rebuild retry ledger",
            ));
        }
        drop(ledger);
        if state
            .fence
            .max_local_by_slot
            .values()
            .any(|v| *v == 0 || *v > MAX_LOCAL_SERIES_ID)
        {
            return Err(ContractError::CorruptFormat(
                "invalid rebuild allocator high watermark",
            ));
        }
        let defs = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("rebuild definitions count"))?;
        for _ in 0..defs {
            let def = SeriesDef::decode(&mut r)?;
            if !def.first_origin.is_visible_at(wm)
                || state
                    .fence
                    .max_local_by_slot
                    .get(&def.series_id.slot())
                    .copied()
                    .unwrap_or(0)
                    < def.series_id.local()
            {
                return Err(ContractError::CorruptFormat(
                    "definition outside rebuild prefix",
                ));
            }
            state.apply_durable_definition(&def, self.published_node_lsn)?;
        }
        let parts = validated_parts(&body[MAGIC.len() + r.pos()..], &state, wm)?;
        let next_part_id = self
            .next_part_id
            .checked_add(parts.len() as u64)
            .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
        let mut outputs = Vec::with_capacity(parts.len());
        for (part_id, part) in (self.next_part_id..next_part_id).zip(parts) {
            let mut rows = Reader::new(part);
            let mut scopes: BTreeMap<ScopeId, Vec<TimedSample>> = BTreeMap::new();
            while !rows.is_empty() {
                let (scope, sample) = read_row(&mut rows)?;
                scopes.entry(scope).or_default().push(sample);
            }
            let path = self.root.join(l0_part_filename(part_id));
            let meta = write_l0_part_file(
                self.fs.as_ref(),
                &path,
                part_id,
                tablet_id,
                scopes,
                self.config.zstd_level,
            )
            .inspect_err(|_| self.set_poisoned())?;
            Arc::make_mut(&mut state.l0_parts).insert(part_id, meta);
            outputs.push(path);
        }
        let obsolete = self.tablet_part_paths(tablet_id);
        let mut tracker = self.wal_tracker.clone();
        tracker.unregister_tablet(tablet_id);
        tracker.upsert_tablet_cut(tablet_id, cut)?;
        let mut tablets = self.tablets.clone();
        tablets.insert(tablet_id, state);
        self.publish_manifest_with_files(
            tablets,
            Some(tracker),
            next_part_id,
            &outputs,
            &obsolete,
            Some(tablet_id),
        )?;
        Ok(cut)
    }
}
