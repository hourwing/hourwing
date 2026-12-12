# Hot and historical reads under local memory targets

**2026-12-12. Single-host development measurements.**

The [process budget](../configuration.md#process-memory-targets) sizes caches and admission controls. The experiment covers the read fallback and the cost of keeping less of the inverted index resident. It also tracks the identities that continue to live in the series directory.

## Workload and checks

Three new processes per run, two server threads each, on one Apple silicon host with 48 GiB of physical RAM. The loopback product path used mTLS, real disk sync, RF=2, 64 tablets, and the same `large` route with shared width 32. The host sandbox blocked memory discovery inside the server. Its reported fallback capacity was 1 GiB, so both explicit targets were below the 60% share. Linux hierarchy detection was covered by unit tests. No memory cgroup was imposed for these runs.

- Each five-second wave has ten 20,000-series batches and ten queries, paced every 500 ms. Nine batches update 180,000 current counters. The tenth writes samples three hours older, outside the two-hour active window. This is a chosen workload mix. It does not measure the traffic mix of a live customer.
- The first two waves warm the stores. Each measured run then submits 100 writes and 100 queries over ten waves, offering 40,000 samples/s at 2 QPS. Latencies start at scheduled submission and include driver queueing. There are no client retries. The wave deadline applies to write acknowledgements.
- Each wave has three single-ID queries, three grouped rates, three range rates and one historical query against the previous acknowledged wave. The fixed-history panel checks all 20 groups. The rotating-history panel checks a particular historical ID. The panel percentiles cover only 10 or 30 requests and equal the largest observations.
- After the timed phase the probe exports all raw points, checking each ID, timestamp and value. It compares the epoch and durable and committed watermarks of every primary and secondary over mTLS. All processes then stop and reopen their own disks. The probe audits the raw points again and allows up to 60 seconds after the export for dual coverage to converge. Time spent waiting for coverage is reported separately.

## Results

Full uses a 512 MiB process target with 64 MiB per node for label indexes. Hot and Rotate use a 256 MiB target and a 4 MiB label cap per node. Scan keeps the 256 MiB target and sets the label cap to zero. Rotate assigns new identities to the historical tenth of each wave. All other runs reuse the same 200,000 identities.

| Run | Write p99 ms | Query p99 ms | Single ID p99 ms | Grouped p99 ms | Range p99 ms | Historical p99 ms | Late waves | Extra recovery wait (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 108.38 | 125.99 | 48.78 | 127.08 | 125.99 | 63.6 | 0 | 3.474 |
| Hot | 128.22 | 130.66 | 38.23 | 117.56 | 134.4 | 73.51 | 0 | 3.416 |
| Scan | 250.38 | 264.09 | 201.21 | 268.05 | 258.14 | 169.38 | 0 | 2.874 |
| Rotate | 118.96 | 128.89 | 32.94 | 118.76 | 136.96 | 42.57 | 0 | 2.387 |

Each run returned correct answers to 100 queries and acknowledged all 100 timed batches. All 2,400,000 points per run, including the warm-up, matched both before and after restart. Every audit verified all 64 replica pairs. The four runs together wrote 9,600,000 points. Reading them twice does not increase the write count.

| Run | Peak RSS by node (MiB) | Eager index heap (MiB) | Hot postings charge (MiB) | Demoted indexes | Hot hits / misses | Time-index fallbacks |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 205.0 / 197.1 / 247.9 | 21.29 | 0.00 | 0 | 0 / 0 | 0 |
| Hot | 221.0 / 200.1 / 228.1 | 7.51 | 0.65 | 83 | 2646 / 54 | 0 |
| Scan | 170.8 / 184.4 / 215.4 | 0.00 | 0.00 | 128 | 0 / 0 | 6400 |
| Rotate | 280.1 / 291.8 / 340.8 | 7.61 | 2.87 | 107 | 2737 / 1173 | 0 |

RSS numbers are separate process high-water marks over the original server lifetime, including the first full export. The heap estimate and cache charge are summed across three processes at the end of the timed interval. The hit, miss and fallback counts are tablet-level candidate lookups. A hot cache miss can be filled by scanning the series directory. An uncachable selector uses the time indexes and staging rows. Neither counter is a count of end-user errors.

Hot served 98.0% of its posting cache lookups from retained entries. This excludes eager lookups. With rotating historical IDs, the logical directory grew from 220,000 to 420,000 identities while active series stayed at 180,000. Inserts invalidate the affected directory version, so the same cache saw 2737 hits and 1173 misses. The primary identity map and series definitions still grow with the number of distinct IDs. The longer-term test must hold the active count steady through multiple expiration windows and track the RSS trend during sustained writes.

## Interpretation and reproduction

These short runs exercise the different access paths under fixed load. Each configuration ran once. They do not establish maximum throughput, a hard RSS cap, or capacity at 10M or 100M series. Comparing the full and smaller targets changes admission and page caching along with the label budget. The Hot and Scan rows isolate the effect of switching off label caching at the same target.

The highest per-process RSS in Rotate was 340.8 MiB against a 256 MiB target. With the same 4 MiB label allowance and fixed historical IDs it was 228.1 MiB. In Rotate the shared label caches evicted 978 entries and finished with 11.59 MiB of charges across three 4 MiB pools. The increase in process memory cannot be attributed solely to the directory. The number of uncheckpointed staging rows at the end also differed across runs, and peak RSS includes the raw export. Keeping the label cache within budget does not bound the entire working set.

During development, a three-wave run with an intentionally tiny 48 MiB target completed with peak RSS of 171–177 MiB per server. This is direct evidence that the configured target cannot be used as a hard process limit. An earlier ten-wave run without a label cache saw 126.66 ms write p99 and 117.54 ms query p99. Those runs used earlier builds, before the final accounting for queued inserts. The difference from the final Scan row warrants repeated trials before attributing a particular slowdown to cache size.

Use the same Cargo test-profile binary for both invocations. Run them separately from builds and other benchmarks.

```sh
python3 -B bench/product-path/memory-tiers.py engine/target/debug/hourwing --out fixed.json
python3 -B bench/product-path/memory-tiers.py engine/target/debug/hourwing --out rotate.json --targets 256:4 --rotate-archive
```

The [fixed-history receipt](2026-12-12-memory-tiers-fixed.json) and [rotating-history receipt](2026-12-12-memory-tiers-rotate.json) include the executable digest, all limits and sampled cache counters, latency percentiles, per-wave lag, and both audits.
