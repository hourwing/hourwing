// SPDX-License-Identifier: Apache-2.0
use super::*;

pub(super) fn assert_pages(
    bitmap: &EntityBitmap<'_>,
    directory: &Arc<ReplicaSeriesDirectory>,
    cut: ReadWatermark,
    window: TimeRange,
    filter: EntityQuery<'_>,
) {
    let expected = bitmap
        .select_ids(directory, OWNER.scope, cut, window, filter)
        .unwrap();
    let mut page = Vec::with_capacity(1);
    let filter = EntityQuery {
        max_bytes: bitmap.page_read_bytes(page.capacity()),
        ..filter
    };
    assert_eq!(
        filter.max_bytes,
        bitmap.retained_bytes()
            + bitmap.max_windows() * size_of::<TimeRange>()
            + page.capacity() * size_of::<SeriesId>()
    );
    let mut next = bitmap
        .select_id_pages(directory, OWNER.scope, cut, window, filter, 1)
        .unwrap();
    let mut actual = Vec::new();
    for _ in bitmap.ids() {
        assert_eq!(next(&mut page), Ok(1));
        actual.extend_from_slice(&page);
    }
    assert_eq!(next(&mut page), Ok(0));
    assert!(page.is_empty());
    assert_eq!(actual, expected);
}

#[test]
fn dense_and_sparse_scans_share_a_small_buffer_but_keep_their_own_filters() {
    let mut pool = pool(None);
    let shards: Vec<_> = (0..130).map(|i| i.to_string()).collect();
    let series = shards
        .iter()
        .enumerate()
        .map(|(i, shard)| {
            let mut pairs = labels(if i < 65 { OLD } else { NEXT });
            pairs.push(("shard", shard.as_str()));
            (1, pairs)
        })
        .collect();
    let ids = write(&mut pool, OWNER.scope, series, true);
    let directory = pool.primary_resolve_snapshot(TABLET).unwrap().2;
    let cut = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    let history = EntityHistory::build(OWNER, &[NEXT, OLD], BUDGET).unwrap();
    let bitmap = current(&pool).entity_bitmap(&history, API, BUDGET).unwrap();
    let all = bitmap
        .select_ids(&directory, OWNER.scope, cut, WINDOW, query(API))
        .unwrap();
    assert_eq!(all, ids);
    let mut page = Vec::with_capacity(3);
    let mut filter = EntityQuery {
        max_bytes: bitmap.page_read_bytes(page.capacity()),
        ..query(API)
    };
    assert_eq!(
        bitmap.select_ids(&directory, OWNER.scope, cut, WINDOW, filter),
        Err(EntityError::Budget)
    );
    let mut dense = bitmap
        .select_id_pages(&directory, OWNER.scope, cut, WINDOW, filter, 16)
        .unwrap();
    assert_eq!(dense(&mut Vec::new()), Err(EntityError::InvalidInput));
    assert_eq!(dense(&mut page), Ok(3));
    assert_eq!(page, &all[..3]);

    filter.labels = &[("status", "200"), ("shard", "129")];
    let rare = bitmap
        .select_ids(
            &directory,
            OWNER.scope,
            cut,
            WINDOW,
            EntityQuery {
                max_bytes: BUDGET,
                ..filter
            },
        )
        .unwrap();
    assert_eq!(rare, [ids[129]]);
    let mut sparse = bitmap
        .select_id_pages(&directory, OWNER.scope, cut, WINDOW, filter, 16)
        .unwrap();
    for _ in 0..8 {
        assert_eq!(sparse(&mut page), Ok(16));
        assert!(page.is_empty());
    }
    assert_eq!(sparse(&mut page), Ok(2));
    assert_eq!(page, rare);
    assert_eq!(sparse(&mut page), Ok(0));
    for chunk in all[3..].chunks(3) {
        assert_eq!(dense(&mut page), Ok(chunk.len()));
        assert_eq!(page, chunk);
    }
    assert_eq!(dense(&mut page), Ok(0));
    assert!(page.is_empty());
    assert_eq!(page.capacity(), 3);

    // Charge capacity even for an empty Vec. Admission failure cannot skip
    // any candidates on the retry with a smaller buffer.
    filter.max_bytes -= 1;
    let mut retry = bitmap
        .select_id_pages(&directory, OWNER.scope, cut, WINDOW, filter, 130)
        .unwrap();
    assert_eq!(retry(&mut page), Err(EntityError::Budget));
    let mut smaller = Vec::with_capacity(2);
    assert_eq!(retry(&mut smaller), Ok(130));
    assert_eq!(smaller, rare);
}

#[test]
fn pages_reject_changed_scope_snapshot_and_reopened_directory() {
    let mut pool = pool(None);
    let owned = write(&mut pool, OWNER.scope, vec![(1, labels(OLD))], true);
    let foreign = write(&mut pool, ScopeId(3), vec![(1, labels(OLD))], true);
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    let history = EntityHistory::build(OWNER, &[OLD], BUDGET).unwrap();
    let bitmap = current(&pool).entity_bitmap(&history, API, BUDGET).unwrap();
    let directory = pool.primary_resolve_snapshot(TABLET).unwrap().2;
    let cut = ReadWatermark::new(EPOCH, TabletSeq(2));
    let filter = query(API);
    assert!(!bitmap.contains(foreign[0]));
    assert_eq!(
        bitmap.select_ids(&directory, OWNER.scope, cut, WINDOW, filter),
        Ok(owned.clone())
    );
    assert_pages(&bitmap, &directory, cut, WINDOW, filter);
    let error = |scope, watermark, window, query, limit| {
        bitmap
            .select_id_pages(&directory, scope, watermark, window, query, limit)
            .err()
    };
    assert_eq!(
        error(ScopeId(3), cut, WINDOW, filter, 1),
        Some(EntityError::ScopeMismatch)
    );
    let prior = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    let instant = TimeRange::inclusive(19, 19).unwrap();
    let wrong = query(Entity::Pod(OLD.pod_uid));
    let invalid = EntityQuery {
        labels: &[("status", "")],
        ..filter
    };
    for failure in [
        error(OWNER.scope, prior, WINDOW, filter, 1),
        error(OWNER.scope, cut, instant, filter, 1),
        error(OWNER.scope, cut, WINDOW, wrong, 1),
        error(OWNER.scope, cut, WINDOW, invalid, 1),
        error(OWNER.scope, cut, WINDOW, filter, 0),
    ] {
        assert_eq!(failure, Some(EntityError::InvalidInput));
    }
    let tiny = EntityQuery {
        max_bytes: bitmap.retained_bytes() - 1,
        ..filter
    };
    assert_eq!(
        error(OWNER.scope, cut, WINDOW, tiny, 1),
        Some(EntityError::Budget)
    );

    let fs = Arc::clone(pool.fs());
    drop(directory);
    drop(pool);
    let reopened = Pool::open_shared(
        fs,
        "/bitmap",
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let (fence, _, directory, _) = reopened.primary_resolve_snapshot(TABLET).unwrap();
    assert_eq!(fence.committed_seq, cut.committed_seq);
    assert!(matches!(
        bitmap.select_id_pages(&directory, OWNER.scope, cut, WINDOW, filter, 1),
        Err(EntityError::InvalidInput)
    ));
    let fresh = current(&reopened)
        .entity_bitmap(&history, API, BUDGET)
        .unwrap();
    assert_eq!(
        fresh.select_ids(&directory, OWNER.scope, cut, WINDOW, filter),
        Ok(owned)
    );
    assert_pages(&fresh, &directory, cut, WINDOW, filter);
}
