# Short-outage prefix evidence

Run the existing loopback probe with a fresh work directory for each case.
The optional flag selects the `large` tenant with shared K of 32 for both
writes and export. Omitting it keeps the original traffic and checks.

```sh
python3 bench/product-path/failover-probe.py "$BINARY" "$WORK" leader 1 stop --return-prefix
```

Repeat for a follower and for `kill`. Use the actual tablet counts in the
results. Wide routing alone does not guarantee that every tablet received data.
This is a three-process experiment. It supplies no physical-host result.

## Reading one run

1. Check the exit status and `timeline.json`. The probe still compares each
   HTTP 204 with the exported series, timestamp and value, and checks the two
   replicas' roles, epochs and durable and committed positions on all 32 tablets.
   An unsuccessful request can still be visible.
2. Inspect `return-prefix.json`. The `before` map gives the returning node's
   committed positions on caught-up replicas just before signaling it. Writers
   continue during this read, so these are lower bounds at exit. The probe checks
   the local process identity over peer TLS before and after the restart.
3. Read `events` in order, matching tablet and epoch. They cover the restarted
   process through the final observation, including any subsequent redistribution
   in that interval. A change with a null `cut` is a reclaim. Otherwise `cut`
   is the primary's enrollment position. Null `kept_through` means fresh enrollment.
   A numeric value is the actual lineage-verified keep point clipped to the cut.
   Zero is possible even when the store accepted a rejoin.
4. Compare `previous_prefix` (locally committed and continuously covered before
   the change) and `kept_prefix` (continuously covered from sequence one after
   rejoin, capped at the keep point). An inherited hole can shorten the latter.
   `known_prefix` remembers the largest such prefix observed for this tablet
   across changes in this process, including a reclaim followed by a fresh move.
   `audit.reused_tablets` lists populated pre-signal tablets seen keeping their
   prefix on re-enrollment. A tablet never re-enrolled may have kept its role or
   left the pair. Check final placement in `status-after.json`.

## Accounting

Peer STATUS reports the counters under `storage.repair`. Prometheus adds
`hourwing_repair_` and `_total` to the counter names. `kept_prefix_seqs`
sums retained contiguous prefix lengths per enrollment. `rejoin_tail_seqs`
sums cut minus keep for accepted rejoins. Repeated changes count again.
Neither quantity counts unique samples. One sequence can carry many samples.

Each installed page reports its minimum and maximum sample origin sequences
and five disjoint buckets. The decoder measures the bytes consumed by each
sample, even when one page spans multiple pending ranges.

| Bucket | Sample origin at request time |
| --- | --- |
| `covered` | Already covered locally, including an island between pending ranges |
| `prior_prefix` | Pending now, within a known earlier local prefix |
| `rejoin_tail` | Pending above keep through cut for this rejoin |
| `fresh` | Pending for a fresh enrollment outside any known local prefix |
| `other` | Inherited hole, unmatched epoch or otherwise uncertain |

Sum `backfill_<bucket>_rows` to recover `backfill_rows`. Sum
`backfill_<bucket>_sample_bytes` and add `audit.non_sample_bytes` to recover
`backfill_bytes`, the complete installed reply bodies including definitions,
headers, retry state and page markers. `backfill_received_bytes` also counts
returned bodies that did not install, including error replies. These counters
exclude transport framing, partial RPC failures and local disk writes.

The audit fails on missing or inconsistent measurements, evicted events
(only the last 128 are retained), uninstalled reply bytes, incomplete coverage,
no populated rejoin, shortened prefixes, overlap with a pre-signal or known
prefix, or nonzero `covered`, `prior_prefix` or `other` rows. Inspect the
issues before attributing a failure to recopy. Missing evidence is inconclusive.

Fresh placement can legitimately transfer old data new to this node. A
rejoin tail can include writes during handoff or balancing. Neither class
identifies wall-clock outage writes. A clean audit applies only to observed
re-enrollments and installed sample payloads on this returning process.
Aggregate backfill volume alone cannot establish prefix reuse.
