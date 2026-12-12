# Local hot and cold series churn

`churn.py` runs three local Hourwing processes with two replicas per tablet,
64 tablets and the `large` tenant spread over 32 shared routes. It uses the
cluster and resource helpers from `capacity.py` and the readiness and replica
checks from `online-scale.py`. All traffic stays on loopback. Each run creates
fresh temporary data and removes it after shutdown. Both restarts reuse that
data. This measures one host, including the Python writer's CPU cost.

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

1. A round has two timed waves of `--series` IDs each. The hot wave refreshes
   the same IDs from zero on every round, with sample timestamps five seconds
   apart. Each cold wave gets a new, disjoint block of IDs. Cold timestamps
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
and checks one export partition at a time. These checks cover visible raw
data, including expired IDs. The export API merges physical copies.

## Read the receipt

- `completed` means all stages finished and all four audits passed.
  `stages` records elapsed seconds and completion for each launch, readiness
  wait, workload, audit and stop. Failed runs record the error and partial
  progress where possible. On an interrupted wave, counts cover only ACKs
  collected by the driver.
- `within_deadlines` covers every hot and cold wave, including the first.
  Each gets one `--period` in seconds. Batches are paced from one monotonic
  start time. An overrun consumes the next wave's time. The final ACK
  determines the deadline result before any rounding. `ack_samples_s`
  includes scheduled idle time and overruns. Probe and late writes are
  outside this calculation. There are no write retries.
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
  Historical IDs continue to accumulate even with a constant active set.
- Each cold wave records `memory_counters` from the three nodes after the
  timed ACK and RSS sample. Compare heap buffers, mapped and touched file
  lengths, released bytes, postings charges, packed time ranges and pending
  staging rows and compactions across rounds. These counters overlap. The RSS band still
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
receive explicit cardinality quotas, sized for at least two million IDs or
the planned distinct count, whichever is larger.
