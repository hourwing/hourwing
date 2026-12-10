// SPDX-License-Identifier: Apache-2.0
use hourwing_tablet_contract::{
    Epoch, SlotRange, TabletFenceState, TabletId, TabletRole, TabletSeq,
};

fn assert_progress(fence: &mut TabletFenceState, request: u64, expected: u64) {
    let previous = fence.committed_seq;
    let observed = fence.advance_committed_seq(TabletSeq(request));
    assert_eq!(
        (observed, fence.committed_seq),
        (TabletSeq(expected), TabletSeq(expected)),
        "role={:?} epoch={:?} durable={:?} previous={previous:?} request={request}",
        fence.role,
        fence.installed_epoch,
        fence.durable_seq
    );
}

#[test]
fn a_surviving_replicas_committed_prefix_is_monotone_and_bounded_by_its_disk() {
    let slots = SlotRange::new(0, 127).unwrap();
    for role in [TabletRole::Primary, TabletRole::Secondary] {
        for durable in 0..=4 {
            let mut disk = TabletFenceState::new(TabletId(1), slots, Epoch(1), role).unwrap();
            for seq in 1..=durable {
                disk.record_durable_write(Epoch(1), TabletSeq(seq), &[])
                    .unwrap();
            }
            for before in 0_u64..=6 {
                for after in 0_u64..=6 {
                    let mut survivor = disk.clone();
                    let first = before.min(durable);
                    assert_progress(&mut survivor, before, first);
                    survivor.advance_incumbent_epoch(Epoch(2)).unwrap();
                    assert_eq!(survivor.committed_seq, TabletSeq(first));
                    survivor
                        .record_durable_write(Epoch(2), TabletSeq(durable + 1), &[])
                        .unwrap();
                    assert_progress(&mut survivor, after, first.max(after.min(durable + 1)));

                    if role == TabletRole::Secondary {
                        survivor.promote_to_primary(Epoch(3)).unwrap();
                        assert_eq!(survivor.committed_seq, TabletSeq(durable + 1));
                        assert_progress(&mut survivor, 0, durable + 1);
                    }
                }
            }
        }
    }
}
