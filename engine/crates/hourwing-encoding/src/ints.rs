//! Integer run codecs used for timestamps and decimal mantissas.
//!
//! All arithmetic is wrapping, which is a bijection on i64, so any input round-trips.

use crate::varint::{put_varint, varint_len, Reader};
use crate::DecodeError;

pub const MODE_CONST: u8 = 0;
pub const MODE_DELTA_CONST: u8 = 1;
pub const MODE_DELTA: u8 = 2;
pub const MODE_DOD: u8 = 3;
/// Only for timestamps: identical to the previous run's timestamps; nothing is stored.
pub const MODE_SAME_PREV: u8 = 4;

/// Encodes `a` (non-empty). The first value is stored relative to `base`.
/// Returns the chosen mode.
pub fn encode_run(a: &[i64], base: i64, out: &mut Vec<u8>) -> u8 {
    debug_assert!(!a.is_empty());
    put_varint(out, a[0].wrapping_sub(base));
    if a.len() == 1 || a.iter().all(|&v| v == a[0]) {
        return MODE_CONST;
    }
    let d0 = a[1].wrapping_sub(a[0]);
    let mut delta_const = true;
    let mut delta_bytes = 0usize;
    let mut dod_bytes = varint_len(d0);
    let mut prev = a[0];
    let mut prev_d = d0;
    for (i, &v) in a.iter().enumerate().skip(1) {
        let d = v.wrapping_sub(prev);
        delta_bytes += varint_len(d);
        if i >= 2 {
            dod_bytes += varint_len(d.wrapping_sub(prev_d));
        }
        if d != d0 {
            delta_const = false;
        }
        prev = v;
        prev_d = d;
    }
    if delta_const {
        put_varint(out, d0);
        return MODE_DELTA_CONST;
    }
    if dod_bytes < delta_bytes {
        put_varint(out, d0);
        let mut prev_d = d0;
        for w in a[1..].windows(2) {
            let d = w[1].wrapping_sub(w[0]);
            put_varint(out, d.wrapping_sub(prev_d));
            prev_d = d;
        }
        MODE_DOD
    } else {
        for w in a.windows(2) {
            put_varint(out, w[1].wrapping_sub(w[0]));
        }
        MODE_DELTA
    }
}

/// Decodes `n` values appended to `out`.
pub fn decode_run(
    r: &mut Reader<'_>,
    mode: u8,
    n: usize,
    base: i64,
    out: &mut Vec<i64>,
) -> Result<(), DecodeError> {
    if n == 0 {
        return Err(DecodeError::new("empty run"));
    }
    let first = base.wrapping_add(r.varint()?);
    out.push(first);
    match mode {
        MODE_CONST => {
            out.extend(std::iter::repeat_n(first, n - 1));
        }
        MODE_DELTA_CONST => {
            let d = r.varint()?;
            let mut v = first;
            for _ in 1..n {
                v = v.wrapping_add(d);
                out.push(v);
            }
        }
        MODE_DELTA => {
            let mut v = first;
            for _ in 1..n {
                v = v.wrapping_add(r.varint()?);
                out.push(v);
            }
        }
        MODE_DOD => {
            let mut d = r.varint()?;
            let mut v = first.wrapping_add(d);
            out.push(v);
            for _ in 2..n {
                d = d.wrapping_add(r.varint()?);
                v = v.wrapping_add(d);
                out.push(v);
            }
        }
        _ => return Err(DecodeError::new("bad int mode")),
    }
    Ok(())
}

/// Consumes exactly the bytes [`decode_run`] reads for `n` values and returns the first value.
pub fn skip_run(r: &mut Reader<'_>, mode: u8, n: usize, base: i64) -> Result<i64, DecodeError> {
    if n == 0 {
        return Err(DecodeError::new("empty run"));
    }
    let first = base.wrapping_add(r.varint()?);
    let rest = match mode {
        MODE_CONST => 0,
        MODE_DELTA_CONST => 1,
        MODE_DELTA => n - 1,
        MODE_DOD => (n - 1).max(1),
        _ => return Err(DecodeError::new("bad int mode")),
    };
    for _ in 0..rest {
        r.uvarint()?;
    }
    Ok(first)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn rt(a: &[i64], base: i64) -> u8 {
        let mut b = Vec::new();
        let mode = encode_run(a, base, &mut b);
        let mut out = Vec::new();
        let mut r = Reader::new(&b);
        decode_run(&mut r, mode, a.len(), base, &mut out).unwrap();
        assert!(r.is_empty());
        assert_eq!(out, a);
        let mut skipped = Reader::new(&b);
        assert_eq!(skip_run(&mut skipped, mode, a.len(), base).unwrap(), a[0]);
        assert!(skipped.is_empty());
        mode
    }

    #[test]
    fn modes() {
        assert_eq!(rt(&[5], 0), MODE_CONST);
        assert_eq!(rt(&[5, 5, 5], 3), MODE_CONST);
        assert_eq!(rt(&[0, 15000, 30000, 45000], 0), MODE_DELTA_CONST);
        assert_eq!(rt(&[1, 50, 3, 99, 4], 0), MODE_DELTA);
        assert_eq!(rt(&[0, 15000, 30001, 45000, 60002, 75001], 0), MODE_DOD);
        rt(&[i64::MIN, i64::MAX, 0, i64::MIN], i64::MAX);
    }

    proptest! {
        #[test]
        fn roundtrip(a in proptest::collection::vec(any::<i64>(), 1..100), base in any::<i64>()) {
            rt(&a, base);
        }

        #[test]
        fn roundtrip_small(a in proptest::collection::vec(-3i64..3, 1..100)) {
            rt(&a, 0);
        }
    }
}
