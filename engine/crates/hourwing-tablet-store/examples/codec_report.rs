//! Codec report: bytes/sample of the Hourwing part page codec vs a VM-style
//! per-series block encoder (decimal ints + const/delta-const/nearest-delta(2) + zstd, ported from
//! VictoriaMetrics v1.155.0 `lib/encoding/encoding.go: marshalInt64Array` for the lossless
//! integer path, precisionBits=64) and vs Gorilla-style XOR, on several value shapes.
//!
//! Hourwing pages are built by the product encoder (`build_encoded_sample_section`, zstd level 1)
//! and also carry each sample's `OriginSeq`; every scrape round is one sub-batch, so `tablet_seq`
//! advances by one per round. VM's block header (81 bytes serialized single node,
//! zstd-compressed with neighbours in index.bin) and Hourwing's page index entries are reported
//! separately as `header` columns. Labels/index are not included. This measures codecs, not total
//! disk use.
//!
//! `cargo run --release -p hourwing-tablet-store --example codec_report`

use hourwing_encoding::varint::put_varint;
use hourwing_encoding::xor;
use hourwing_tablet_contract::{
    Epoch, OriginSeq, SampleValue, SeriesId, SlotId, TabletSeq, TimedSample,
};
use hourwing_tablet_store::build_encoded_sample_section;

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// VM `getCompressLevel` for timestamp/value payloads.
fn vm_level(n: usize) -> i32 {
    match n {
        0..=64 => 1,
        65..=256 => 2,
        257..=1024 => 3,
        1025..=4096 => 4,
        _ => 5,
    }
}

/// VM `isGauge`.
fn vm_is_gauge(a: &[i64]) -> bool {
    if a.len() < 2 {
        return false;
    }
    let mut resets = 0;
    let mut prev = a[0];
    if prev < 0 {
        return true;
    }
    for &v in &a[1..] {
        if v < prev {
            if v < 0 || v > (prev >> 3) {
                return true;
            }
            resets += 1;
        }
        prev = v;
    }
    if resets <= 2 {
        return false;
    }
    resets > (a.len() >> 3)
}

/// VM `marshalInt64Array` with precisionBits=64 (nearest delta == exact delta). Returns payload
/// bytes (excluding the first value, which VM stores in the block header).
fn vm_marshal(a: &[i64]) -> usize {
    if a.iter().all(|&v| v == a[0]) {
        return 0; // MarshalTypeConst
    }
    let d0 = a[1].wrapping_sub(a[0]);
    if a.windows(2).all(|w| w[1].wrapping_sub(w[0]) == d0) {
        let mut b = Vec::new();
        put_varint(&mut b, d0);
        return b.len(); // MarshalTypeDeltaConst
    }
    let mut b = Vec::new();
    if vm_is_gauge(a) {
        for w in a.windows(2) {
            put_varint(&mut b, w[1].wrapping_sub(w[0]));
        }
    } else {
        // nearest_delta2: first delta, then deltas of deltas
        put_varint(&mut b, d0);
        let mut pd = d0;
        for w in a[1..].windows(2) {
            let d = w[1].wrapping_sub(w[0]);
            put_varint(&mut b, d.wrapping_sub(pd));
            pd = d;
        }
    }
    if b.len() >= 128 {
        let z = zstd::bulk::compress(&b, vm_level(a.len())).unwrap();
        if (z.len() as f64) <= 0.9 * b.len() as f64 {
            return z.len();
        }
    }
    b.len()
}

struct Shape {
    name: &'static str,
    gen: fn(u64, usize) -> Vec<f64>,
    /// Exactly representable as short decimals (VM's conversion is then lossless and ported).
    decimal: bool,
}

fn gauge_0_100(seed: u64, n: usize) -> Vec<f64> {
    // avalanche gauge: new uniform 0..100 every 2 scrapes
    (0..n)
        .map(|k| (splitmix(seed ^ (k as u64 / 2)) % 100) as f64)
        .collect()
}

fn counter_rand(seed: u64, n: usize) -> Vec<f64> {
    let mut acc = splitmix(seed) % 100;
    (0..n)
        .map(|k| {
            if k > 0 && k % 2 == 0 {
                acc += splitmix(seed ^ (k as u64 / 2)) % 100;
            }
            acc as f64
        })
        .collect()
}

fn gauge_float(seed: u64, n: usize) -> Vec<f64> {
    // e.g. CPU fraction with 2 decimals
    (0..n)
        .map(|k| ((splitmix(seed ^ k as u64) % 10_000) as f64) / 100.0)
        .collect()
}

fn gauge_binary_float(seed: u64, n: usize) -> Vec<f64> {
    // not decimal: a float computed by division (forces XOR in Hourwing)
    (0..n)
        .map(|k| (splitmix(seed ^ k as u64) % 1000) as f64 / 7.0)
        .collect()
}

fn constant(_seed: u64, n: usize) -> Vec<f64> {
    vec![1.0; n]
}

fn main() {
    let shapes = [
        Shape {
            name: "avalanche gauge (int 0..99, changes every 2nd scrape)",
            gen: gauge_0_100,
            decimal: true,
        },
        Shape {
            name: "avalanche counter (+rand 0..99 every 2nd scrape)",
            gen: counter_rand,
            decimal: true,
        },
        Shape {
            name: "decimal gauge (2 decimals)",
            gen: gauge_float,
            decimal: true,
        },
        Shape {
            name: "binary float gauge (x/7)",
            gen: gauge_binary_float,
            decimal: false,
        },
        Shape {
            name: "constant 1",
            gen: constant,
            decimal: true,
        },
    ];
    let series = 2048usize;
    println!("series={series}, 15 s scrape interval, regular timestamps; bytes per sample (payload only)");
    println!("| shape | samples/series | Hourwing pages | Hourwing page index | VM-style blocks (ts+values) | VM headers (81 B raw) | XOR values + VM ts |");
    println!("|---|---:|---:|---:|---:|---:|---:|");
    for sh in &shapes {
        for &n in &[1usize, 2, 20, 80, 240, 1440, 5760] {
            let ts: Vec<i64> = (0..n as i64)
                .map(|k| 1_700_000_000_000 + k * 15_000)
                .collect();
            let vals: Vec<Vec<f64>> = (0..series)
                .map(|s| (sh.gen)(s as u64 * 7919 + 1, n))
                .collect();
            let samples: Vec<TimedSample> = (0..series)
                .flat_map(|s| {
                    let series_id = SeriesId::encode(SlotId(0), s as u64 + 1).unwrap();
                    let row = &vals[s];
                    ts.iter()
                        .zip(row)
                        .enumerate()
                        .map(move |(k, (&t, &v))| TimedSample {
                            series_id,
                            timestamp_ms: t,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float(v),
                            origin: OriginSeq::new(Epoch(1), TabletSeq(k as u64 + 1), 0),
                        })
                })
                .collect();
            let section = build_encoded_sample_section(samples, 1).unwrap();
            let mut index = Vec::new();
            for entry in &section.page_entries {
                entry.encode(&mut index);
            }
            let hourwing = section.page_bytes.len() as f64 / (series * n) as f64;
            let hourwing_headers = index.len() as f64 / (series * n) as f64;
            // VM: one block per series (<= 8192 rows)
            let mut vm = 0usize;
            let mut xorb = 0usize;
            for v in vals.iter() {
                let ints: Vec<i64> = v.iter().map(|&x| (x * 100.0).round() as i64).collect();
                // decimal conversion: integers stay as is; 2-decimal values scale by 100; the
                // binary-float shape is not exactly decimal (VM would round at 1e12 precision).
                let ints = if v.iter().all(|x| x.fract() == 0.0) {
                    v.iter().map(|&x| x as i64).collect()
                } else {
                    ints
                };
                vm += vm_marshal(&ts) + vm_marshal(&ints);
                let mut b = Vec::new();
                xor::encode(v, &mut b);
                xorb += b.len() + vm_marshal(&ts);
            }
            let vmb = vm as f64 / (series * n) as f64;
            let vm_h = 81.0 / n as f64;
            let xo = xorb as f64 / (series * n) as f64;
            let vm_col = if sh.decimal {
                format!("{vmb:.3}")
            } else {
                "n/a".to_string()
            };
            println!("| {} | {n} | {hourwing:.3} | {hourwing_headers:.3} | {vm_col} | {vm_h:.3} | {xo:.3} |", sh.name);
        }
    }
    println!();
    println!("Notes: the VM-style column ports VM's lossless integer path. For the binary-float shape VM's");
    println!("decimal conversion is lossy (conversionPrecision 1e12) and is not ported: n/a. VM compresses");
    println!(
        "block headers with zstd in index.bin, so its real header cost is below the raw 81 B."
    );
}
