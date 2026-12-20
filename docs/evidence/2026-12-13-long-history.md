# Twelve minutes of fixed and growing history

This is an incomplete baseline on [d8abaed](https://github.com/hourwing/hourwing/commit/d8abaed6171ba812805d541b188f0de8da832f2f). The [receipts](2026-12-13-long-history.json) include the binary and probe hashes, the memory guard failure and the status of each audit. A failed audit is never counted as a pass.

## Conditions

One Apple M4 Pro with 48 GiB and a shared disk ran three two-thread processes, 64 tablets, a shared placement width of 32 and synchronous RF=2. Each process had a 256 MiB memory target. The target guides internal budgets and does not cap process RSS. The desktop was also used for development. The fixed run overlapped other build activity near the end.

Each five-second round wrote 90,000 active IDs and 10,000 cold points in batches of 10,000 with two writers. A fresh cluster ran each case. The fixed run reused the same 10,000 inactive IDs. The rotating run added 10,000 every round. The historical timestamps are three hours apart, so the oldest input is 18 days old. This covers 720 seconds of actual time. It crosses the retry ledger's ten-minute lifetime but cannot establish stability over a full two-hour active window or a retention cycle.

## Observations

All RSS values are the sum over three processes in MiB. The median, span and linear slope use the last 72 round-end readings. The memory check uses a span of at most 64 MiB. The ID column includes the additional 1,000-ID expiry test. The final two counters are sampled at round 144 before the expiry test.

| Cold IDs | IDs with expiry probe | Median | Span | MiB per round | Bounds indexes | L1 merges | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Rotating | 1,531,000 | 482.95 | 89.2 | 0.802 | 9,006 | 1,773 | Fail |
| Fixed | 101,000 | 321.3 | 48.6 | 0.463 | 9,090 | 1,803 | Fail |

The rotating run used 161.65 MiB more at the median. Both runs had zero L1 merges through round 72. Both accumulated about 9,000 time indexes by round 144. Mixing very old points and recent writes in a single L1 file can exceed the seven-day merge limit for small tenants. Similar file counts with very different label and identity buffers mean that file count alone does not explain the RSS gap.

## Verification

| Audit | Rotating | Fixed |
| --- | --- | --- |
| Live | 14,401,000 points, 64 pairs | 14,401,000 points, 64 pairs |
| Restart | Incomplete, 64 pairs | 14,401,000 points, 64 pairs |
| Late writes | Not run | Incomplete, 64 pairs |
| Second restart | Not run | Not run |

The point checks compare the exported labels, timestamps and values with the external ledger. Pair checks compare the current primary and secondary roles, epochs and durable and committed sequence numbers. They do not compare two independently exported local copies.

Both timed phases met their original collection deadlines. The rotating run failed the RSS check. During the first post-restart export the host reported memory pressure level 2 and the guard stopped the run. The monitor and the finalizer both tried to terminate the children, losing a shutdown status. The live export had already matched all 14,401,000 acknowledged points. The post-restart read did not finish, and no late writes were attempted.

The fixed run met the 64 MiB band. It completed the first restart audit, accepted 100,000 late points and then hit the same pressure guard during the late-data export. It also lost a shutdown status. Neither run reached the final restart. Both recorded zero swap growth. Host pressure includes other applications and builds, so neither pressure event can be attributed to the engine alone. The guard thresholds were unchanged.

## Reproduction

Use a clean checkout at the source revision above. Run the two commands separately, allowing the machine to return to normal pressure between runs.

```sh
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
python3 -B bench/product-path/churn.py "$binary" --series 90000 --cold-per-period 10000 --rounds 144 --batch 10000 --period 5 --node-target-mib 256 --out rotating.json
python3 -B bench/product-path/churn.py "$binary" --series 90000 --cold-per-period 10000 --rounds 144 --batch 10000 --period 5 --node-target-mib 256 --out fixed.json --reuse-cold-ids
```

## 2026-12-20 `S3 W1b/c` rerun (passed)

Re-ran the exact 144-round pair on the same Apple M4 Pro host (`48 GiB`, `hourwing` SHA-256 `f477c8fa…`) with `history_pair.py --block 24 --require-both-phases --check-schedule` after landing tiered LSM `LabelIndex::Pages` (`≤ 6` runs), `SlotLocalBounds` pruning, online L1 churn-cohesion planning, and spillable `RetryLedger` ([design](../design-proposals/high-cardinality.md#w1bc-bounded-old-generation-probes-window-pruning--churn-memory-plateau-design-2026-12-20)). Both runs completed all 144 timed rounds (`0` late periods, `max_lag_ms = 0`, `cold_p99_ms = 135.25 / 136.45 ms < 500 ms`), the real 2h active-expiry probe, and **all 4 full audits across two restarts** (`14,401,000` points live & restarted, `14,501,000` points late-live & late-restarted, `64/64` replica pairs, `0` page failures).

| Cold IDs | IDs with expiry probe | Block 121–144 median (MiB) | Hot / Cold tail span (MiB, `≤ 64`) | Tail slope (MiB/round) | Bounds indexes | L1 merges | Paged label imgs / Retry paged | `history_pair.py` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Rotating | 1,531,000 | **289.0** (`-40.2%` vs 483.0) | **51.7 / 51.8** (vs 89.2 fail) | **0.245** (diff **0.132**, vs 0.802) | **4,071** (vs 9,006) | **4,690** (vs 1,773) | `256` (`4.0/rep ≤ 6`) / `117,385` | **Pass** |
| Fixed | 101,000 | **208.3** (`-35.2%` vs 321.3) | **38.7 / 39.0** (vs 48.6) | **0.114** (vs 0.463) | **2,831** (vs 9,090) | **4,704** (vs 1,803) | `0` / `117,482` | **Pass** |

- `history_pair.py --block 24 --require-both-phases --check-schedule` exited `0` (`passed: true`, `run_gates_passed: true`, `both_phases_within_band: true`, `fixed_failures: []`, `rotating_failures: []`).
- Restart peaks (`ru_maxrss` per node): fixed `[87.5, 95.6, 87.5]` / `[85.0, 87.8, 61.1]` MiB; rotating `[135.4, 140.5, 138.9]` / `[109.7, 98.8, 103.2]` MiB.
- Scope note: as with the original 144-round run, this covers 720 s of wall time (crossing the 10 m retry ledger and 18 days of sample time plus the real active-expiry probe); 4 consecutive 2 h active-window rollovers (`8 h`) are additionally verified deterministically in `cardinality::tests::w1b_fixed_and_rotating_ids_plateau_across_four_two_hour_active_windows`, while a literal 6 h+6 h wall-clock soak remains an independent-host / release-soak check. Compact summary recorded in [`2026-12-18-w1-churn-baseline.json`](2026-12-18-w1-churn-baseline.json) under `"s3_w1bc_20261220"`.
