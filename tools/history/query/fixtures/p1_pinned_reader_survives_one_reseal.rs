#[test]
fn p1_pinned_reader_survives_one_reseal() {
    let td = tempfile::tempdir().expect("tempdir");
    let sel_all = parse_selector("hw_pod_cpu_usage_seconds_total").expect("parse_selector");

    // --- Part A: Deterministic two-thread barrier proving `pread` succeeds after `unlink` ---
    let tid_barrier = Arc::new((
        std::sync::Mutex::new((None::<std::thread::ThreadId>, false, false)),
        std::sync::Condvar::new(),
    ));
    let p_race_dir = td.path().join("cp4_tid_race");
    let race_postings = Arc::new(
        ChunkedPostingsIndex::open(
            TidBarrierFs {
                inner: RealFs::default(),
                state: Arc::clone(&tid_barrier),
            },
            &p_race_dir,
            ChunkedPostingsConfig {
                window_span_ms: 60_000,
                max_cache_bytes: 0, // force every bitmap lookup to pread from the open handle!
            },
        )
        .expect("open race_postings"),
    );

    let mut gen1_expected = Vec::new();
    for i in 0..10u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record");
        gen1_expected.push(sid);
    }
    gen1_expected.sort_unstable();
    let info1 = race_postings
        .seal_window(2, 0)
        .expect("seal gen1")
        .expect("info1");
    assert_eq!(info1.segment_gen, 1);

    let race_gen1_file = p_race_dir.join("tpost-00000002-0000000000000000-0000000000000001.seg");
    assert!(race_gen1_file.exists());

    let p_r2 = Arc::clone(&race_postings);
    let tb_r2 = Arc::clone(&tid_barrier);
    let sel_r2 = sel_all.clone();
    let race_jh = std::thread::spawn(move || {
        {
            let mut g = tb_r2.0.lock().expect("lock");
            g.0 = Some(std::thread::current().id());
        }
        p_r2.select_window_with_stats(2, 0, &sel_r2)
    });

    // Wait until `race_jh` has exited `state.read()` and paused BEFORE executing `inner.read_at`.
    {
        let (lock, cv) = &*tid_barrier;
        let g = lock.lock().expect("lock");
        let (g, _) = cv
            .wait_timeout_while(g, std::time::Duration::from_secs(10), |s| !s.1)
            .expect("wait reader hit");
        assert!(g.1, "reader must reach the pinned handle");
    }

    // Writer appends series 10..20 and re-seals `(2, 0)`, unlinking `race_gen1_file` on disk!
    let mut gen2_expected = gen1_expected.clone();
    for i in 10..20u64 {
        let sid = SeriesId::encode(SlotId(2), i + 1).expect("sid");
        let owned = build_churn_labels(i as usize);
        race_postings
            .record_series_in_window(2, 0, sid, &as_borrowed(&owned))
            .expect("record gen2");
        gen2_expected.push(sid);
    }
    gen2_expected.sort_unstable();
    let info2 = race_postings
        .seal_window(2, 0)
        .expect("seal gen2 while reader paused")
        .expect("info2");
    assert_eq!(info2.segment_gen, 2);
    assert!(
        !race_gen1_file.exists(),
        "gen-1 segment path must already be unlinked on disk before reader resumes"
    );

    // Release reader: its `pread`s execute on the already-unlinked open fd with ZERO `ENOENT`!
    {
        let (lock, cv) = &*tid_barrier;
        let mut g = lock.lock().expect("lock");
        g.2 = true;
        cv.notify_all();
    }
    let (got_unlinked_snap, _) = race_jh
        .join()
        .expect("join race reader")
        .expect("reader must succeed without ENOENT after unlink");
    assert_eq!(got_unlinked_snap, gen1_expected);

    let (got_after_reseal, _) = race_postings
        .select_window_with_stats(2, 0, &sel_all)
        .expect("query gen2");
    assert_eq!(got_after_reseal, gen2_expected);
}
