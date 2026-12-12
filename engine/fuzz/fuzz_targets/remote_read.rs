//! Remote read requests, raw and as a Snappy block, as `/api/v1/read` decodes them.
#![no_main]

use hourwing_remote::read::decode_request;
use hourwing_remote::snappy_decompress;
use libfuzzer_sys::fuzz_target;

/// `REMOTE_READ_MAX_DECODED` on the server.
const MAX_DECODED: usize = 4 << 20;

fuzz_target!(|data: &[u8]| {
    check(data);
    let mut raw = Vec::new();
    if snappy_decompress(data, MAX_DECODED, &mut raw).is_ok() {
        check(&raw);
    }
});

fn check(raw: &[u8]) {
    if let Ok(queries) = decode_request(raw) {
        for query in queries {
            for matcher in &query.matchers {
                assert!(raw.len() >= matcher.name.len() + matcher.value.len());
            }
        }
    }
}
