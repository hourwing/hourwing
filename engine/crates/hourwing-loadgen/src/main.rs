//! hourwing-loadgen: benchmark load generator and harness helpers for Hourwing phase 1.
//!
//! Subcommands: `gen`, `replay`, `sink`, `verify`, `query`.

mod args;
mod counter_state;
mod dataset;
mod gen;
mod http;
mod query;
mod replay;
mod sink;
mod util;
mod verify;
mod workload;

const USAGE: &str = "\
hourwing-loadgen <command> [--flag value ...]

gen     pre-generate avalanche-shaped remote-write payloads
        --series N | --targets T  [--gauges 400 --counters 100 --series-per-metric 100]
        --rounds R --out DIR [--round-offset N] [--start-ms MS] [--seed 1] [--batch 2000]
        [--churn-every E [--churn FRACTION]] [--threads N] [--force]
        [--counter-state [--previous-window DIR]]
        --rounds counts rounds in this dataset. --round-offset is the absolute first round (default 0).
        A nonzero --round-offset requires --start-ms, the timestamp of target 0 in absolute round 0.
        --counter-state requires an explicit --round-offset and writes a continuation checkpoint.
        After round 0, provide the immediately preceding completed dataset as --previous-window.
replay  send a generated data set
        --url http://HOST:PORT/api/v1/write --dir DIR [--concurrency 32] [--rate SAMPLES_PER_S]
        [--alternate-url http://HOST:PORT/r/KEY/api/v1/write]
        [--duration SECONDS] [--result FILE] [--progress FILE.csv] [--threads 4]
        [--preload auto|true|false] [--timeout 30] [--max-retries 50]
        [--first-request I] [--requests N] [--readahead-mib 256] [--progress-interval 5]
        [--order series|shards|none]  (series and shards preserve order within each series)
        With --alternate-url, even shards go to --url and odd shards go to --alternate-url.
        Shard = absolute request index modulo manifest requests_per_round, including on resume.
        Mixed replay requires requests_per_round even with --order none.
        Both URLs share one replay schedule, concurrency limit, rate and duration.
sink    null remote-write receiver (snappy-decompresses, replies 204)
        [--listen 127.0.0.1:9301] [--threads N] [--decode]
verify  export random series and compare with the generator's expected samples
        --url http://HOST:PORT --dir DIR [--series 20] [--seed S] [--result FILE]
query   open-loop HTTP query load at a fixed rate with per-query latency percentiles
        --url http://HOST:PORT --queries FILE [--qps 40] [--duration 60] [--warmup 5]
        [--concurrency 64] [--timeout 30] [--threads 2] [--result FILE]
        FILE: one JSON object per line: {\"name\": ..., \"path\": \"/api/v1/query\", \"params\": {...}}.
        Latency counts from each request's scheduled send time. The first 200 response of
        each query is canonicalized and hashed so runs over the same data can be compared.
        [--check-results exact|vm] verifies every measured response on fixed data.
        vm permits 1e-12 numeric drift for B2 Q3 matrices only.
";

fn main() {
    let argv: Vec<String> = std::env::args().collect();
    let Some(cmd) = argv.get(1) else {
        eprint!("{USAGE}");
        std::process::exit(2);
    };
    let rest = &argv[2..];
    let r = match cmd.as_str() {
        "gen" => gen::run(rest),
        "replay" => replay::run(rest),
        "sink" => sink::run(rest),
        "verify" => verify::run(rest),
        "query" => query::run(rest),
        "help" | "-h" | "--help" => {
            print!("{USAGE}");
            Ok(())
        }
        other => Err(format!("unknown command {other:?}\n{USAGE}")),
    };
    if let Err(e) = r {
        eprintln!("hourwing-loadgen {cmd}: error: {e}");
        std::process::exit(1);
    }
}
