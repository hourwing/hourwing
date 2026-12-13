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
