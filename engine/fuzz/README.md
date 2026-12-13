# Fuzz Targets

Coverage-guided fuzzing ([libFuzzer](https://llvm.org/docs/LibFuzzer.html) through [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz)) of the inputs that clients control. A release build aborts on a panic, so a panic here is a remote crash.

| Target | Input | Checks besides panics, hangs and memory |
| --- | --- | --- |
| `remote_write` | A Remote Write 1.0 or 2.0 body, raw and as a Snappy block | A decoded series decodes to the same labels and sample bits after re-encoding. An accepted native histogram encodes to the length `sample_len` predicts, decodes to the same bits and answers bucket and quantile queries |
| `otlp` | An OTLP metrics request, as protobuf and as JSON | Every Remote Write chunk the conversion writes decodes again, each series has a metric name and each exemplar label a name, and rejected points never outnumber the points |
| `remote_read` | A remote read request, raw and as a Snappy block | Matchers borrow from the request |
| `promql` | PromQL text, durations, numbers and matcher regular expressions | |

The crate is outside the engine workspace, so stable builds and `cargo test --workspace` never compile it. It needs a nightly toolchain:

```bash
cargo install cargo-fuzz
cd engine/fuzz
cargo +nightly fuzz run remote_write -- -max_total_time=300
cargo +nightly fuzz run promql -- -max_total_time=300 -dict=promql.dict
```

A failure leaves the input in `artifacts/<target>/`; reproduce it with `cargo +nightly fuzz run <target> artifacts/<target>/<file>`. The [Fuzz workflow](../../.github/workflows/fuzz.yml) runs every target for five minutes twice a week and on demand, carries each corpus over to the next run in the Actions cache, and uploads failing inputs.
