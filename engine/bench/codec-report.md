# Codec report

Produced by `cargo run --release -p cdb-encoding --example codec_report` (deterministic; no timing).
Payload bytes per sample only (timestamps + values), 2048 series, regular 15 s timestamps.
The VM-style column is a port of VictoriaMetrics v1.155.0 `marshalInt64Array` (lossless integer path,
precisionBits=64, VM zstd level rule), one block per series; VM block headers (81 B serialized, single
node) are listed separately because VM zstd-compresses them with neighbours in index.bin. Labels, index
and WAL are not included: total disk use is measured by `bench/ingest.sh`, not here.

series=2048, 15 s scrape interval, regular timestamps; bytes per sample (payload only)
| shape | samples/series | cdb pages | cdb page headers | VM-style blocks (ts+values) | VM headers (81 B raw) | XOR values + VM ts |
|---|---:|---:|---:|---:|---:|---:|
| avalanche gauge (int 0..99, changes every 2nd scrape) | 1 | 1.208 | 0.010 | 0.000 | 81.000 | 8.000 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 2 | 0.605 | 0.005 | 1.500 | 40.500 | 6.000 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 20 | 0.644 | 0.003 | 1.158 | 4.050 | 2.225 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 80 | 0.638 | 0.003 | 1.087 | 1.012 | 1.909 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 240 | 0.637 | 0.002 | 0.813 | 0.338 | 1.840 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 1440 | 0.639 | 0.003 | 0.686 | 0.056 | 1.811 |
| avalanche gauge (int 0..99, changes every 2nd scrape) | 5760 | 0.643 | 0.003 | 0.635 | 0.014 | 1.808 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 1 | 1.208 | 0.010 | 0.000 | 81.000 | 8.000 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 2 | 0.605 | 0.005 | 1.500 | 40.500 | 6.000 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 20 | 0.622 | 0.003 | 1.419 | 4.050 | 2.318 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 80 | 0.621 | 0.003 | 1.371 | 1.012 | 1.968 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 240 | 0.622 | 0.002 | 1.357 | 0.338 | 1.754 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 1440 | 0.623 | 0.003 | 0.960 | 0.056 | 1.827 |
| avalanche counter (+rand 0..99 every 2nd scrape) | 5760 | 0.628 | 0.003 | 0.832 | 0.014 | 1.900 |
| decimal gauge (2 decimals) | 1 | 2.208 | 0.010 | 0.000 | 81.000 | 8.000 |
| decimal gauge (2 decimals) | 2 | 2.072 | 0.005 | 2.512 | 40.500 | 9.388 |
| decimal gauge (2 decimals) | 20 | 2.230 | 0.003 | 2.070 | 4.050 | 7.970 |
| decimal gauge (2 decimals) | 80 | 2.073 | 0.003 | 2.032 | 1.012 | 7.849 |
| decimal gauge (2 decimals) | 240 | 2.043 | 0.002 | 2.024 | 0.338 | 7.824 |
| decimal gauge (2 decimals) | 1440 | 2.025 | 0.003 | 2.021 | 0.056 | 7.813 |
| decimal gauge (2 decimals) | 5760 | 2.022 | 0.003 | 2.020 | 0.014 | 7.812 |
| binary float gauge (x/7) | 1 | 3.698 | 0.010 | n/a | 81.000 | 8.000 |
| binary float gauge (x/7) | 2 | 3.641 | 0.005 | n/a | 40.500 | 9.086 |
| binary float gauge (x/7) | 20 | 3.044 | 0.003 | n/a | 4.050 | 7.444 |
| binary float gauge (x/7) | 80 | 2.973 | 0.003 | n/a | 1.012 | 7.297 |
| binary float gauge (x/7) | 240 | 2.950 | 0.002 | n/a | 0.338 | 7.263 |
| binary float gauge (x/7) | 1440 | 2.955 | 0.003 | n/a | 0.056 | 7.251 |
| binary float gauge (x/7) | 5760 | 2.980 | 0.003 | n/a | 0.014 | 7.250 |
| constant 1 | 1 | 0.017 | 0.010 | 0.000 | 81.000 | 8.000 |
| constant 1 | 2 | 0.009 | 0.005 | 1.500 | 40.500 | 6.000 |
| constant 1 | 20 | 0.005 | 0.003 | 0.150 | 4.050 | 1.500 |
| constant 1 | 80 | 0.005 | 0.003 | 0.037 | 1.012 | 1.125 |
| constant 1 | 240 | 0.005 | 0.002 | 0.013 | 0.338 | 1.042 |
| constant 1 | 1440 | 0.005 | 0.003 | 0.002 | 0.056 | 1.007 |
| constant 1 | 5760 | 0.002 | 0.003 | 0.001 | 0.014 | 1.002 |

Notes: the VM-style column ports VM's lossless integer path. For the binary-float shape VM's
decimal conversion is lossy (conversionPrecision 1e12) and is not ported: n/a. VM compresses
block headers with zstd in index.bin, so its real header cost is below the raw 81 B.

## Reading

- Avalanche gauge/counter data (integer values, changing every second scrape): cdb pages are 0.62-0.64 B/sample at every run length because the timestamp column of runs that share timestamps costs about one byte per run. VM-style per-series payload needs long runs to get there (0.64 for gauges at 5760 samples, 0.83 for counters), and short runs pay its per-block header.
- Decimal float gauges: parity (2.02-2.07 vs 2.02-2.07).
- Non-decimal floats (x/7): cdb falls back to byte-aligned XOR and pays about 2.95-3.7 B/sample while keeping the exact bits. VM converts such values to decimals with `conversionPrecision = 1e12`, which is lossy; that path is not ported here, so no VM number is given. Expect VM to be smaller on this shape at lower fidelity; measure it on real data before claiming either way.
- Gorilla-style XOR for values (with VM-style timestamps) is 1.8-7.8 B/sample here, so XOR is only used when decimal is not lossless.
