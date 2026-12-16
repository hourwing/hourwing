# Local hot and cold series churn

`churn.py` runs three local Hourwing processes with two replicas per tablet,
64 tablets and the `large` tenant spread over 32 shared routes. It uses the
cluster and resource helpers from `capacity.py` and the readiness and replica
checks from `online-scale.py`. All traffic stays on loopback. Each run creates
fresh temporary data and removes it after shutdown. Both restarts reuse that
data. This measures one host, including the Python writer's CPU cost.

## Separate active churn from historical growth on a single node

Run [history-memory.py](history-memory.py) with Python 3.11 or newer from the
repository root. It starts one server at a time with a fresh directory, two
tablets, one thread and a 512 MiB memory target. Each command needs a fresh
output path. The client stops on a failed request, an incorrect query, low
scratch space or elevated macOS memory pressure.

```sh
python3 -B bench/product-path/history-memory.py "$BINARY" fixed fixed.json 768
python3 -B bench/product-path/history-memory.py "$BINARY" history history.json 768
python3 -B bench/product-path/history-memory.py "$BINARY" recent recent.json 768
```

Each of two tenants sends 1,024 recurring recent series and 1,024 other
series per round. In `fixed` the other IDs repeat three hours in the past.
In `history` they rotate at the same old timestamps. In `recent` they
rotate within the two-hour activity window. Each checkpoint checks the
current, first and latest cohorts for both tenants. It records RSS just
after writing, then three readings after the queries and a two-second
pause. Throughput includes client encoding and safety checks, excluding
these pauses. The request p99 measures the HTTP round trip.

For continuous writes, use Python with `psutil` available and add
`--continuous`. For example, run the following with a fresh output path.

```sh
python3 -B bench/product-path/history-memory.py "$BINARY" history history-live.json 1536 --continuous
python3 -B bench/product-path/history-memory.py "$BINARY" history history-four.json 3072 --continuous --tenants 4
```

The default new-series burst is 2,000,000 per tenant. A fast run of 3,072
rounds with two tenants can reach that limit and stop with HTTP 429. The
second example keeps the quota and splits each round across four tenants.
Each request carries 512 recurring and 512 rotating series. There are still
4,096 samples and 2,048 recurring series per round. Report the four-tenant
run separately because it changes both request size and tenant count.

In this mode a thread in the client samples the server's RSS at a nominal
10 ms interval. Actual intervals include client scheduling delays. Each
checkpoint also takes a final reading and scrapes counters. All pod checks
and the idle pause run after the last write. The `write_trace` pairs are
monotonic milliseconds and RSS in KiB. Use `write_p50_kib`, `write_p99_kib`
and `write_max_kib` for each write interval. The sampled maximum can miss
shorter spikes. Here `rss_kib` is the immediate reading and
`post_query_samples_kib` contains the three readings after the pause.

Compare the same checkpoints across fresh processes. The
[continuous write comparison](../../docs/evidence/2026-12-15-write-residency.md)
also groups consecutive samples into blocks of 384 rounds. The single-node
probe samples selected pods and records component counters. The longer
replicated churn audit below checks complete exports and replica progress.

## Measure RF=2 write residency on one host

Use [replicated-history.py](replicated-history.py) with the same Python
environment as the continuous single-node probe. It launches three local
processes with mutual TLS, eight tablets, two copies per tablet, a 512 MiB
target per process and one worker thread per process. Two tenants each use
four shared routes. The default quotas and both WAL syncs remain enabled.

```sh
python3 -B bench/product-path/replicated-history.py "$BINARY" fixed rf2-fixed.json 192
python3 -B bench/product-path/replicated-history.py "$BINARY" history rf2-history.json 384
python3 -B bench/product-path/replicated-history.py "$BINARY" history rf2-extended.json 1536
```

Use fresh output names and repeat the first two runs three times per build.
The third command extends the history to 3,147,776 business series. Treat
one extended run as a diagnostic and report it separately. Each
tenant sends 1,024 recurring and 1,024 historical samples per round. Check
the exact combined primary count and the sum of both copies' directory sizes
at each checkpoint. After the write phase the client reads eight-series
pods through all three HTTP endpoints and compares the committed and durable
watermarks on both replicas of every tablet.

Each row of `trace_ms_and_node_kib` contains elapsed milliseconds and RSS
in KiB for nodes 1, 2 and 3 in order. Sum the three readings in each row
before computing a cluster percentile or peak. The individual peaks may
occur at different times. The sum can count shared pages multiple times.
Keep it separate from physical host memory and independent-host results.

Inspect each node separately for a growing queue of sealed generations.
Subtract `label_index_paged_series` from `label_index_series` on that node.
The difference includes each tablet's open generation as well as any
generations waiting to be paged. Compare that count with
`label_index_heap_bytes`, the active population and the pending durable
staging rows. Check the same values after writes stop. See the
[measured comparison](../../docs/evidence/2026-12-16-replica-memory.md).

## Run

From the repository root, set `BINARY` to an existing Hourwing executable.
Choose a new output filename for each run. The script refuses to overwrite a
receipt. The first example uses small cohorts to exercise the full sequence.

```sh
python3 -B bench/product-path/churn.py "$BINARY" --out churn-small.json \
  --series 1000 --batch 250 --rounds 8 --period 1
```

To measure a 90% recurring and 10% historical sample mix, use one shared
deadline for both cohorts in each period. A late hot batch cannot reset
the deadline of the following cold batch. The split is a workload choice.

```sh
python3 -B bench/product-path/churn.py "$BINARY" --out mixed.json \
  --series 90000 --cold-per-period 10000 --rounds 24 --period 5 \
  --batch 10000 --node-target-mib 256
```

### Labels shared by several series

Use `--series-per-pod 512` to add a `pod` label shared by each group of 512
consecutive series IDs. The group size applies before routing. One tablet
usually sees a much shorter list. The default payload stays unchanged.
Run both fresh and fixed cold IDs with the same group size and batch schedule.
Check the label index heap, write latency, pending staging rows and RSS
separately. The four history audits and dashboard point checks include the pod
label. The [single-tablet example](../../engine/crates/hourwing-tablet-contract/examples/label_churn.rs)
can isolate index costs for known list sizes without starting a cluster.

### Fixed cold IDs

For a paired control run, keep the binary and workload settings above,
choose a separate receipt and add `--reuse-cold-ids`. This switch is off
by default and requires `--cold-per-period`.

```sh
python3 -B bench/product-path/churn.py "$BINARY" --out mixed-fixed.json \
  --series 90000 --cold-per-period 10000 --rounds 24 --period 5 \
  --batch 10000 --node-target-mib 256 --reuse-cold-ids
```

Both runs use the same batch sizes, numeric values and timed sample offsets
relative to each run's start. Each period writes 90,000 hot samples and
10,000 historical samples against one five-second deadline. The control
writes the same 10,000 cold IDs each time, advancing the historical
timestamp by three hours. The expiry probe uses separate IDs. The first
two audits check 2,401,000 points each. The two audits after late writes
check 2,501,000 each.

| Receipt field or check | Fresh cold IDs | Fixed cold IDs |
| --- | ---: | ---: |
| `reuse_cold_ids` | false | true |
| Distinct cold IDs | 240,000 | 10,000 |
| `unique_ids` including the probe | 331,000 | 101,000 |
| Directory entries across both replicas | 662,000 | 202,000 |
| Points per cold ID after late writes | 2 in the first block, 1 elsewhere | 25 |

Compare RSS growth per round and the storage counters under both workloads.
The control holds cold cardinality fixed while history per cold ID grows.
Differences can also reflect changes in data placement and compaction.

```sh
python3 -B bench/product-path/history_pair.py mixed-fixed.json mixed.json --block 8 --require-both-phases
```

This checks that both receipts use the same executable, load and limits.
Also keep the host, allocator environment and competing work identical.
The command checks four audits per run and reconstructs the aggregate RSS at
each cold-wave end. Each block shows the minimum and median for both runs and
the difference between medians (rotating minus fixed). The minimum is the
lowest simultaneous three-process total. A rising minimum can reveal growth
under transient peaks. A widening gap warrants investigation even if each run
passes. A flat gap cannot clear a failed deadline or the absolute RSS gate.

Check `hot_phase` as well. It repeats the comparison **after the hot writes**
in each period, before the cold labels arrive. File pages touched by the hot
path can already have been reclaimed by the time the cold wave ends.
`both_phases_within_band` requires all four tail spans to fit the same band.
Both fields are null for two older compact receipts without hot samples.
The comparison rejects a pair with only one set of hot samples. These extra
diagnostics leave each underlying run's acceptance gate unchanged.

Use `--require-both-phases` for acceptance. The pair can pass only if
`run_gates_passed` and `both_phases_within_band` are both true. Missing
hot measurements then make the input invalid. Omit this flag to inspect
older compact receipts with the original end-of-period criteria.

With both original JSON files, add `--check-schedule` to recalculate the
expected ID range, sample timestamps, values and ACK count for every wave,
including expiry and late writes. The check compares elapsed time plus
dispatch delay against the shared deadline and rejects inconsistent flags.
With 90,000 hot and 10,000 cold IDs every five seconds, the cold wave has
500 ms. The report gives its nearest-rank P99 elapsed time, the number of
late periods and the worst lag. A period counts once even when both waves
finish late. This check runs offline and needs the per-wave records.

The command exits with 0 for a passing pair, 1 for a completed pair with a
failed gate and 2 for incomplete, inconsistent or mismatched inputs.
For a longer comparison, use 144 rounds on **both** sides and `--block 24`.
At five seconds per round each run crosses the ten-minute retry window.

### Concurrent dashboards

To test reads in a separate experiment, add `--dashboard-qps 2` to the
shared-period command and pick a fresh output file. Use a five-second
period and at least three rounds. After two complete rounds, a four-thread
pool schedules a total of two reads per second across the three entry
points. Queries rotate among a single hot series, the hot set's summed
five-minute counter rate, and the first cold series at its oldest
timestamp. The most recent hot timestamp is the previous acknowledged
round. The rate expectation includes the partial window before five
minutes have elapsed.

The `dashboard` receipt counts planned and completed queries and records
per-panel latency from the scheduled tick, including queueing. Each reply
must contain exactly one matching label set, timestamp and value.
Errors are recorded without retries. Missing or incorrect results fail
the run even when every writer met its deadline. Omit the option to keep
the original write-only schedule during churn.

### Alternating waves

The default alternating workload writes 1,801,000 samples across 901,000 distinct IDs.
Allow at least 80 seconds for the timed portion and another 20 to 80 seconds
for the expiry boundary. Startup, exports and restarts take additional time.

```sh
python3 -B bench/product-path/churn.py "$BINARY" --out churn.json \
  --series 100000 --rounds 8 --period 5 --batch 10000 --writers 2
```

For comparisons, keep the arguments and host conditions fixed. Record the
binary SHA-256 from the receipt. Run the offline tests without a binary or
network access with the following command.

```sh
python3 -B -m unittest discover -s bench/product-path -p test_churn.py -v
```

## What the run checks

1. A round has two timed waves. The hot wave refreshes `--series` IDs from
   zero on every round, with sample timestamps five seconds apart. The cold
   wave writes `--cold-per-period` IDs when specified and `--series` otherwise.
   Each cold wave gets a new, disjoint block by default. With
   `--reuse-cold-ids`, all cold waves start at ID `--series`. Cold timestamps
   advance by three hours per round and end three hours before the run's
   anchor. These samples enter as historical data. The expected active count
   after churn is exactly one hot cohort.
2. Hourwing measures activity against wall time. The current window lasts two
   hours, with expiry rounded up to a minute. The probe writes up to 1,000
   extra IDs with timestamps exactly two hours before an upcoming minute
   boundary. It checks the initial count, observes the increase before the
   boundary and waits for the count to fall back to the hot cohort. It allows
   30 seconds for maintenance after the boundary. The receipt includes the
   observed counts and wall times. The probe tests real expiry separately
   from the cold writes, which are already outside the window on arrival.
3. The `live` audit checks the full ledger. After a clean stop and restart,
   `restarted` checks it again. Then two untimed late waves write every hot
   ID and every ID in the first cold block at timestamps older than the
   oldest cold sample. The `late_live` and `late_restarted` audits check
   the extended ledger before and after a second clean restart.

Each audit requires 64 matching primary and secondary replica watermarks,
two directory entries per distinct ID across the cluster, the expected hot
count and no reported maintenance failure. The script reads raw
`/export` results by `instance` with no time filter. It checks every label,
ID, ordered millisecond timestamp and numeric value. It rejects repeated
or missing histories and extra or missing samples. Each value equals the
wave's `value_base` plus the ID. The ledger uses one history per ID block
and checks one export partition at a time. Each partition holds at most
20,000 planned points, counting every historical timestamp, late write and
probe point. The driver sizes partitions for the largest group under both
paired layouts so the same ID keeps the same `instance` label. These checks
cover visible raw data, including expired IDs. The export API merges
physical copies.

## Read the receipt

- `completed` means all stages finished and all four audits passed.
  `stages` records elapsed seconds and completion for each launch, readiness
  wait, workload, audit and stop. Failed runs record the error and partial
  progress where possible. On an interrupted wave, counts cover only ACKs
  collected by the driver.
- `within_deadlines` covers every hot and cold wave, including the first.
  Alternating waves each get one `--period` in seconds. With
  `--cold-per-period`, both waves share a period split in proportion to
  their sample counts. Batches are paced from one monotonic start time.
  An overrun consumes the next wave's time. The final ACK
  determines the deadline result before any rounding. `ack_samples_s`
  includes scheduled idle time and overruns. Probe and late writes are
  outside this calculation. There are no write retries.
- `timed_writes` reports the number of acknowledged hot and cold batches
  and nearest-rank p50 and p99 in milliseconds for a completed timed phase.
  `scheduled_to_ack` starts at each batch's original scheduled time and
  includes queueing and encoding. `http` starts just before the HTTP call.
  Both stop on the response. Neither includes expiry or late-write probes.
  Use the deadline and error fields alongside these percentiles.
- `waves` records per-node RSS in MiB after each wave, elapsed time, ID
  range, sample time in Unix seconds and ACK count. Timed entries also
  include start delay, deadline lag and a missed-deadline flag.
  `peak_total_mib` is the highest sampled sum across the three processes.
  Each stop records separate OS process peaks, which may occur at different
  times.
- `memory` compares aggregate RSS at the end of each cold wave, before the
  probe, exports and restarts. It reports first-to-last growth, per-node
  changes, the range of the final half of the rounds and a least-squares
  slope in MiB per round. The last half must have at least four observations
  for a verdict. With fewer than eight rounds, `plateau` is `null`.
  Otherwise it is true when the tail's maximum minus minimum is at most
  `--plateau-mib` (default 64). This is a finite observation. Inspect the
  slope and repeat with more rounds if memory keeps rising inside the band.
  In the fixed-ID control the receipt omits slopes per 10,000 new cold IDs
  because no new cold IDs arrive after the first period. Per-round slopes
  and the same RSS plateau check apply to both runs.
- Each cold wave records `memory_counters` from the three nodes after the
  timed ACK and RSS sample. Track time-index headers separately from the
  payload with `hourwing_series_bounds_header_bytes` when available. A
  one-row index can retain a header after its payload falls to zero.
  Compare heap buffers, mapped and touched file
  lengths, released bytes, postings charges, packed time ranges and pending
  staging rows and compactions across rounds. Seal counters describe new
  scratch bytes, replaced older runs and reused prefixes. They count
  successful installs. They do not measure physical disk traffic. These
  counters overlap. The RSS band still
  uses the operating system samples alone. A released byte can be read
  again and counted again on the next pass.

The output field `passed` combines the checks. Inspect `failure_reasons`
on failure. Missing storage metrics, a different node target or a paging
error also fail the run. The per-node slopes, aggregate slope per 10,000
new cold IDs and minimum RSS over consecutive eight-round blocks help
identify slow growth within the band. They are diagnostics. The target
sizes engine budgets and does not cap OS residency.

The command exits successfully only when `completed`, `within_deadlines`
and `memory.plateau` are all true. A missed deadline or a growing tail
still allows the correctness checks to finish.

## Resource limits

Keep enough free space on the temporary volume and enough available memory
for the driver and the OS. The guard checks the host before each launch,
samples while the cluster runs (roughly every 0.75 seconds), and checks
again at wave and audit boundaries. Guard failures stop the run.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `--reserve-disk-mib` | 12288 | Minimum free space on the temporary volume |
| `--rss-mib` | 4096 | Maximum sampled sum of storage process RSS |
| `--swap-growth-mib` | 128 | Maximum swap increase from the initial host reading |
| `--node-target-mib` | 1024 | Memory budget passed to each node |
| `--batch` | 10000 | Samples per request, up to 20000 |
| `--writers` | 2 | Maximum concurrent batches, up to 8 |

The guard also requires normal macOS memory pressure or at least 1 GiB
of Linux `MemAvailable`. Sampling can miss short spikes. The RSS limit
excludes Python and other host processes. Only the test tenant and scope
receive explicit cardinality quotas. Both runs use the larger of two million
IDs and the planned distinct count of the fresh-ID run.
