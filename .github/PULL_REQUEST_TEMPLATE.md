## Summary

- What changed and why?

## Durability & Safety Checklist

- [ ] Preserves `#![forbid(unsafe_code)]` across workspace crates
- [ ] No new `unwrap()` / `expect()` in non-test code (`clippy::unwrap_used`)
- [ ] Preserves WAL sync before HTTP 204 on one local copy in single-node mode and both replicas in a cluster. An under-replicated cluster must refuse affected writes.
- [ ] Added or updated unit / integration / fault-simulation tests covering the change

## Verification

```bash
# Paste commands run and summary of results
cargo test --manifest-path engine/Cargo.toml
cargo clippy --manifest-path engine/Cargo.toml --all-targets -- -D warnings
```
