// SPDX-License-Identifier: Apache-2.0

#[path = "batch/capture.rs"]
mod capture;
#[path = "batch/expiry.rs"]
mod expiry;

use super::*;

fn rolling_grant() -> Grant<'static> {
    let mut auth = peer_only();
    auth.generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-a");
    auth
}

fn event_for(
    event_id: &str,
    at_ms: i64,
    service_uid: &str,
    pod_uid: &str,
    instance: &str,
) -> Value {
    let mut event = paired();
    event["event_id"] = json!(event_id);
    event["at_ms"] = json!(at_ms);
    event["service"]["service_uid"] = json!(service_uid);
    event["backend"] = json!({"pod_uid": pod_uid, "instance": instance});
    event
}

#[test]
fn batch_resolves_multiple_backends_in_input_order_and_matches_single_resolve_observed() {
    let capture = rolling();
    let links = capture.register(&[TRACES, LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let pod_a = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
    let pod_c = peer(&mut pool, &[("pod_uid", "pod-c")]);
    let (a, c) = (pod_a.series_id, pod_c.series_id);
    commit(
        &mut pool,
        vec![pod_a, pod_c],
        &[(a, 12, 1.0), (a, 14, 2.0), (c, 14, 3.0), (c, 17, 4.0)],
    );

    let auth = rolling_grant();
    // Deliberately non-chronological order across distinct backends pod-c and pod-a.
    let e0 = one(event_for(
        "obs-c-17",
        17,
        "service-1",
        "pod-c",
        "192.0.2.9:8080",
    ));
    let e1 = one(event_for(
        "obs-a-12",
        12,
        "service-1",
        "pod-a",
        "192.0.2.8:8080",
    ));
    let e2 = one(event_for(
        "obs-c-14",
        14,
        "service-1",
        "pod-c",
        "192.0.2.9:8080",
    ));
    let inputs = [e0.as_slice(), e1.as_slice(), e2.as_slice()];

    let exact = Budget {
        max_queries: 3,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 3,
            max_links: 6,
            ..LinkBudget::MAX
        },
        ..MAX
    };
    let batch = links
        .resolve_observed_batch(&auth, SOURCE, &pool, &inputs, Signals::Both, exact)
        .unwrap();
    let expected_watermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
    assert_eq!(batch.scope, OWNER.scope);
    assert_eq!(batch.cluster, "east");
    assert_eq!(batch.namespace, "prod");
    assert_eq!(batch.tablet, TABLET);
    assert_eq!(batch.watermark, expected_watermark);
    assert_eq!(batch.entries.len(), 3);

    for (idx, (entry, (pod, series, ts))) in batch
        .entries
        .iter()
        .zip([("pod-c", c, 17), ("pod-a", a, 12), ("pod-c", c, 14)])
        .enumerate()
    {
        assert_eq!(entry.source_indices, vec![idx]);
        let single = links
            .resolve_observed(&auth, SOURCE, &pool, inputs[idx], Signals::Both, MAX)
            .unwrap();
        assert_eq!(entry.plan, single);
        assert_eq!(entry.plan.watermark, expected_watermark);
        assert!(entry.plan.gaps.is_empty());
        assert_eq!(entry.plan.conditions.len(), 2);
        for (condition, binding) in entry.plan.conditions.iter().zip([LOGS, TRACES]) {
            assert_eq!(condition.service_uid, "service-1");
            assert_eq!(condition.inferred_via, "observed_via_service");
            assert_eq!(condition.link.owner, OWNER);
            assert_eq!(condition.link.pod_uid, pod);
            assert_eq!(condition.link.binding, binding);
            assert_eq!(condition.link.window, range(ts, ts + 1));
            assert_eq!(
                (
                    condition.link.confirmed_by.series_id,
                    condition.link.confirmed_by.timestamp_ms
                ),
                (series, ts)
            );
        }
    }

    for signal in [Signals::Logs, Signals::Traces] {
        let single_signal = links
            .resolve_observed_batch(&auth, SOURCE, &pool, &inputs, signal, exact)
            .unwrap();
        assert_eq!(single_signal.entries.len(), 3);
        for (idx, entry) in single_signal.entries.iter().enumerate() {
            assert_eq!(entry.source_indices, vec![idx]);
            assert_eq!(
                entry.plan,
                links
                    .resolve_observed(&auth, SOURCE, &pool, inputs[idx], signal, MAX)
                    .unwrap()
            );
        }
    }

    let printed = serde_json::to_string(&batch).unwrap();
    for private in [
        "private-flow-export",
        "obs-c-17",
        "obs-a-12",
        "obs-c-14",
        "caller",
        "event_id",
        "at_ms",
        "instance",
        "192.0.2.",
        "10.96.",
        "slice-c",
        "peer",
        "http_requests_total",
        "never-export-this",
        "://",
    ] {
        assert!(!printed.contains(private), "{private}");
    }

    assert_eq!(
        links.resolve_observed_batch(&auth, SOURCE, &pool, &[], Signals::Logs, MAX),
        Err(LinkError::InvalidInput)
    );
    assert_eq!(
        ServiceLinks::default().resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &inputs,
            Signals::Logs,
            MAX
        ),
        Err(LinkError::Disabled)
    );
}

#[test]
fn duplicate_observations_deduplicate_with_source_indices_and_conflicting_event_id_rejects() {
    let capture = rolling();
    let links = capture.register(&[TRACES, LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let pod_a = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
    let pod_c = peer(&mut pool, &[("pod_uid", "pod-c")]);
    let (a, c) = (pod_a.series_id, pod_c.series_id);
    commit(
        &mut pool,
        vec![pod_a, pod_c],
        &[(a, 14, 1.0), (c, 14, 2.0), (c, 15, 3.0)],
    );

    let auth = rolling_grant();
    let ev_c = event_for("dup-c", 14, "service-1", "pod-c", "192.0.2.9:8080");
    let ev_a = event_for("uniq-a", 14, "service-1", "pod-a", "192.0.2.8:8080");
    let ev_c_compact = one(ev_c.clone());
    let ev_c_pretty = serde_json::to_vec_pretty(&[ev_c.clone()]).unwrap();
    let ev_a_bytes = one(ev_a);

    // Budget allows only 2 unique queries / 2 samples / 4 links across 3 inputs.
    let two_unique = Budget {
        max_queries: 2,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 2,
            max_links: 4,
            ..LinkBudget::MAX
        },
        ..MAX
    };
    let batch = links
        .resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[
                ev_c_compact.as_slice(),
                ev_a_bytes.as_slice(),
                ev_c_pretty.as_slice(),
            ],
            Signals::Both,
            two_unique,
        )
        .unwrap();
    assert_eq!(batch.entries.len(), 2);
    assert_eq!(batch.entries[0].source_indices, vec![0, 2]);
    assert_eq!(batch.entries[1].source_indices, vec![1]);
    assert_eq!(
        batch.entries[0].plan,
        links
            .resolve_observed(&auth, SOURCE, &pool, &ev_c_compact, Signals::Both, MAX)
            .unwrap()
    );
    assert_eq!(
        batch.entries[1].plan,
        links
            .resolve_observed(&auth, SOURCE, &pool, &ev_a_bytes, Signals::Both, MAX)
            .unwrap()
    );

    // Replaying the same observation alone still uses one query slot, not two.
    let one_unique = Budget {
        max_queries: 1,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 1,
            max_links: 2,
            ..LinkBudget::MAX
        },
        ..MAX
    };
    let replayed = links
        .resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[ev_c_compact.as_slice(), ev_c_pretty.as_slice()],
            Signals::Both,
            one_unique,
        )
        .unwrap();
    assert_eq!(replayed.entries.len(), 1);
    assert_eq!(replayed.entries[0].source_indices, vec![0, 1]);
    assert_eq!(replayed.entries[0].plan, batch.entries[0].plan);

    // Reusing the same event_id with a different timestamp contradicts history.
    let conflicting = one(event_for(
        "dup-c",
        15,
        "service-1",
        "pod-c",
        "192.0.2.9:8080",
    ));
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[ev_c_compact.as_slice(), conflicting.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );

    // A multi-row JSON array inside one input element remains InvalidInput.
    let multi_row = serde_json::to_vec(&[ev_c.clone(), ev_c]).unwrap();
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[ev_a_bytes.as_slice(), multi_row.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::InvalidInput)
    );
}

#[test]
fn late_unauthorized_wrong_source_out_of_window_unbound_or_bad_witness_rejects_whole_batch() {
    let capture = rolling();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let pod_a = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
    let pod_c = peer(&mut pool, &[("pod_uid", "pod-c")]);
    let (a, c) = (pod_a.series_id, pod_c.series_id);
    commit(&mut pool, vec![pod_a, pod_c], &[(a, 14, 1.0)]);

    let good = one(event_for(
        "ok-a",
        14,
        "service-1",
        "pod-a",
        "192.0.2.8:8080",
    ));
    let late_c = one(event_for(
        "late-c",
        14,
        "service-1",
        "pod-c",
        "192.0.2.9:8080",
    ));
    let missing_tablet = |g: Grant<'static>| Grant {
        tablet: TabletId(99),
        ..g
    };

    // First input is authorized for pod-a; last input (pod-c) is outside grant.
    // Must fail Forbidden before touching the missing tablet.
    let only_a = Grant {
        generations: BTreeMap::from([("service-1", BTreeSet::from(["pod-a"]))]),
        ..grant().unwrap()
    };
    assert_eq!(
        links.resolve_observed_batch(
            &missing_tablet(only_a),
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Forbidden)
    );

    // Wrong source, out-of-window timestamp, wrong VIP grant, wrong owner, or
    // unauthorized caller on the last item all fail Forbidden before tablet access.
    let wide_missing = || missing_tablet(rolling_grant());
    let other_owner = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let mut wrong_source = event_for("bad-src", 14, "service-1", "pod-c", "192.0.2.9:8080");
    wrong_source["source"] = json!("foreign-flow-export");
    let mut out_of_window = event_for("bad-ts", 14, "service-1", "pod-c", "192.0.2.9:8080");
    out_of_window["at_ms"] = json!(17);
    let mut wrong_caller = event_for("bad-caller", 14, "service-1", "pod-c", "192.0.2.9:8080");
    wrong_caller["caller"]["pod_uid"] = json!("pod-c");
    for (g, src, bad) in [
        (wide_missing(), SOURCE, one(wrong_source)),
        (
            Grant {
                window: range(10, 16),
                ..wide_missing()
            },
            SOURCE,
            one(out_of_window.clone()),
        ),
        (
            wide_missing(),
            FlowGrant {
                until_ms: 16,
                ..SOURCE
            },
            one(out_of_window),
        ),
        (
            Grant {
                tcp_vip: "10.96.0.42:81".parse().unwrap(),
                ..wide_missing()
            },
            SOURCE,
            late_c.clone(),
        ),
        (
            Grant {
                owner: other_owner,
                ..wide_missing()
            },
            SOURCE,
            late_c.clone(),
        ),
        (
            wide_missing(),
            FlowGrant {
                owner: other_owner,
                ..SOURCE
            },
            late_c.clone(),
        ),
        (wide_missing(), SOURCE, one(wrong_caller)),
    ] {
        assert_eq!(
            links.resolve_observed_batch(
                &g,
                src,
                &pool,
                &[good.as_slice(), bad.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Forbidden)
        );
    }

    // Unbound signal fails before tablet access even when all inputs authorize.
    let wide_missing = wide_missing();
    assert_eq!(
        links.resolve_observed_batch(
            &wide_missing,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Both,
            MAX,
        ),
        Err(LinkError::Unbound)
    );
    assert_eq!(
        links.resolve_observed_batch(
            &wide_missing,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unavailable)
    );

    // Pending (uncommitted) sample on the last item rejects the entire batch,
    // advancing committed_seq publishes the shared watermark, stale NaN rejects,
    // and fencing the tablet returns Unavailable.
    let auth = rolling_grant();
    let next = submit(&mut pool, vec![], &[(c, 14, 5.0)]).unwrap();
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, next)
        .unwrap();
    let committed = links
        .resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        )
        .unwrap();
    assert_eq!(committed.watermark, ReadWatermark::new(Epoch::FIRST, next));
    assert_eq!(committed.entries.len(), 2);
    assert_eq!(committed.entries[0].plan.watermark, committed.watermark);
    assert_eq!(committed.entries[1].plan.watermark, committed.watermark);

    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    commit(&mut pool, vec![], &[(c, 14, stale)]);
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[good.as_slice(), late_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unavailable)
    );

    // Contradictory witness label on the last item discards the clean prefix.
    for label in [
        ("k8s_pod_uid", "pod-a"),
        ("k8s_service_uid", "service-2"),
        ("node_uid", "another-node"),
    ] {
        let (_root, mut pool) = setup();
        let clean_a = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
        let bad_c = peer(&mut pool, &[label]);
        let (sa, sc) = (clean_a.series_id, bad_c.series_id);
        commit(
            &mut pool,
            vec![clean_a, bad_c],
            &[(sa, 14, 1.0), (sc, 14, 2.0)],
        );
        assert_eq!(
            links.resolve_observed_batch(
                &auth,
                SOURCE,
                &pool,
                &[good.as_slice(), late_c.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Forbidden)
        );
    }
}

#[test]
fn candidate_direct_traffic_different_uids_and_unproven_gaps_are_never_promoted_or_merged() {
    let capture = recreated();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    commit(
        &mut pool,
        vec![def],
        &[(id, 19, 1.0), (id, 20, 2.0), (id, 25, 3.0), (id, 30, 4.0)],
    );

    let ev_old = event_for("gen-1", 19, "service-1", "pod-a", "192.0.2.8:8080");
    let mut ev_new = event_for("gen-2", 30, "service-2", "pod-b", "192.0.2.8:8080");
    ev_new["caller"] = json!({"pod_uid": "pod-b", "instance": "192.0.2.8:8080"});
    let old_bytes = one(ev_old.clone());
    let new_bytes = one(ev_new.clone());

    // Without service-2 grant, batch fails Forbidden instead of merging generations.
    let old_only = grant().unwrap();
    assert_eq!(
        links.resolve_observed_batch(
            &old_only,
            SOURCE,
            &pool,
            &[old_bytes.as_slice(), new_bytes.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Forbidden)
    );

    // With both generations authorized, each keeps its own Service UID, Pod UID,
    // and exact 1 ms window without spanning the unproven [20, 30) gap.
    let mut both_gens = grant().unwrap();
    both_gens
        .generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    let batch = links
        .resolve_observed_batch(
            &both_gens,
            SOURCE,
            &pool,
            &[old_bytes.as_slice(), new_bytes.as_slice()],
            Signals::Logs,
            MAX,
        )
        .unwrap();
    assert_eq!(batch.entries.len(), 2);
    assert_eq!(batch.entries[0].source_indices, vec![0]);
    assert_eq!(batch.entries[1].source_indices, vec![1]);
    assert_eq!(batch.entries[0].plan.conditions[0].service_uid, "service-1");
    assert_eq!(batch.entries[0].plan.conditions[0].link.pod_uid, "pod-a");
    assert_eq!(
        batch.entries[0].plan.conditions[0].link.window,
        range(19, 20)
    );
    assert_eq!(batch.entries[1].plan.conditions[0].service_uid, "service-2");
    assert_eq!(batch.entries[1].plan.conditions[0].link.pod_uid, "pod-b");
    assert_eq!(
        batch.entries[1].plan.conditions[0].link.window,
        range(30, 31)
    );
    assert_eq!(
        batch.entries[0].plan,
        links
            .resolve_observed(&both_gens, SOURCE, &pool, &old_bytes, Signals::Logs, MAX)
            .unwrap()
    );
    assert_eq!(
        batch.entries[1].plan,
        links
            .resolve_observed(&both_gens, SOURCE, &pool, &new_bytes, Signals::Logs, MAX)
            .unwrap()
    );

    // Candidate-only (VipOnly), direct traffic (ObservedDirect), unproven gap,
    // and stale Service UID at the new instant must reject the whole batch.
    let mut vip_only = ev_new.clone();
    vip_only["event_id"] = json!("vip-only");
    vip_only["backend"] = Value::Null;
    let mut direct = ev_new.clone();
    direct["event_id"] = json!("direct-only");
    direct["service"] = Value::Null;
    let mut in_gap = ev_old.clone();
    in_gap["event_id"] = json!("in-gap");
    in_gap["at_ms"] = json!(25);
    let mut stale_service = ev_new.clone();
    stale_service["event_id"] = json!("stale-svc");
    stale_service["service"]["service_uid"] = json!("service-1");
    for rejected in [vip_only, direct, in_gap, stale_service] {
        let bad_bytes = one(rejected);
        assert_eq!(
            links.resolve_observed_batch(
                &both_gens,
                SOURCE,
                &pool,
                &[old_bytes.as_slice(), bad_bytes.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Unknown)
        );
    }
}

#[test]
fn shared_total_budget_caps_are_not_amplified_per_item() {
    let capture = rolling();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    let a_get = define(&mut pool, OWNER.scope, &[("method", "GET")]);
    let a_put = define(&mut pool, OWNER.scope, &[("method", "PUT")]);
    let c_get = peer(&mut pool, &[("method", "GET")]);
    let c_put = peer(&mut pool, &[("method", "PUT")]);
    let (s0, s1, s2, s3) = (
        a_get.series_id,
        a_put.series_id,
        c_get.series_id,
        c_put.series_id,
    );
    commit(
        &mut pool,
        vec![a_get, a_put, c_get, c_put],
        &[(s0, 14, 1.0), (s1, 14, 2.0), (s2, 14, 3.0), (s3, 14, 4.0)],
    );

    let auth = rolling_grant();
    let ev_a = one(event_for("b-a", 14, "service-1", "pod-a", "192.0.2.8:8080"));
    let ev_c = one(event_for("b-c", 14, "service-1", "pod-c", "192.0.2.9:8080"));
    let inputs = [ev_a.as_slice(), ev_c.as_slice()];

    let one_items = (1..=256)
        .find(|&items| {
            links
                .resolve_observed(
                    &auth,
                    SOURCE,
                    &pool,
                    &ev_a,
                    Signals::Both,
                    Budget {
                        max_items: items,
                        ..MAX
                    },
                )
                .is_ok()
        })
        .unwrap();
    assert_eq!(
        links.resolve_observed(
            &auth,
            SOURCE,
            &pool,
            &ev_a,
            Signals::Both,
            Budget {
                max_items: one_items - 1,
                ..MAX
            },
        ),
        Err(LinkError::Budget)
    );

    // Two unique observations, each scanning 2 samples and emitting 2 links.
    let exact = Budget {
        max_queries: 2,
        max_fanout: 2,
        max_items: one_items * 2,
        links: LinkBudget {
            max_samples: 4,
            max_links: 4,
            ..MAX.links
        },
        ..MAX
    };
    let batch = links
        .resolve_observed_batch(&auth, SOURCE, &pool, &inputs, Signals::Both, exact)
        .unwrap();
    assert_eq!(batch.entries.len(), 2);
    assert_eq!(
        batch
            .entries
            .iter()
            .map(|entry| entry.plan.conditions.len())
            .sum::<usize>(),
        4
    );

    for low in [
        Budget {
            max_queries: 1,
            ..exact
        },
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_items: one_items * 2 - 1,
            ..exact
        },
        Budget {
            lookup_bytes: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_samples: 3,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 3,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                timeout: Duration::ZERO,
                ..exact.links
            },
            ..exact
        },
    ] {
        assert_eq!(
            links.resolve_observed_batch(&auth, SOURCE, &pool, &inputs, Signals::Both, low),
            Err(LinkError::Budget)
        );
    }

    // Hard batch limits reject > MAX_EVENTS (256) even for identical replays,
    // and reject combined bytes > MAX_INPUT_BYTES (256 KiB) even when each input fits.
    let too_many = vec![ev_a.as_slice(); 257];
    assert_eq!(
        links.resolve_observed_batch(&auth, SOURCE, &pool, &too_many, Signals::Logs, MAX),
        Err(LinkError::Budget)
    );

    let mut pad_a = vec![b' '; 140 << 10];
    pad_a.extend_from_slice(&ev_a);
    let mut pad_c = vec![b' '; 140 << 10];
    pad_c.extend_from_slice(&ev_c);
    assert!(links
        .resolve_observed(&auth, SOURCE, &pool, &pad_a, Signals::Logs, MAX)
        .is_ok());
    assert_eq!(
        links.resolve_observed_batch(
            &auth,
            SOURCE,
            &pool,
            &[pad_a.as_slice(), pad_c.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Budget)
    );
}
