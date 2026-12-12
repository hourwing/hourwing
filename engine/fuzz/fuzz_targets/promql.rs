//! PromQL text from `query` and `query_range`, plus the duration, number and regular
//! expression parsers that the HTTP API applies to request parameters and matchers.
#![no_main]

use hourwing_promql::parser::{duration_ms, number, parse_query};
use hourwing_promql::prom_regex;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let _ = parse_query(text);
    let _ = duration_ms(text);
    let _ = number(text);
    if text.len() <= 4096 {
        let _ = prom_regex(text);
    }
});
