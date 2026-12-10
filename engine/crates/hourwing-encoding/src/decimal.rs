//! Lossless float <-> decimal conversion.
//!
//! A value `v` is represented as `(m, e)` with `decode(m, e).to_bits() == v.to_bits()`.
//! Only exponents in `-22..=22` are used, because `10^k` for `k <= 22` is exactly
//! representable as an f64, and only `|m| <= 2^53`, so `m as f64` is exact. `decode` is then a
//! single correctly rounded multiplication or division of two exact values; the encoder
//! verifies every value bit-for-bit, so a value that cannot be represented is reported as
//! `None` and the caller stores it verbatim. Unlike VictoriaMetrics' `decimal.FromFloat`, this
//! never loses precision.

pub const MAX_EXP: i16 = 22;
pub const MAX_MANTISSA: i64 = 1 << 53;

pub const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

pub const POW10_I64: [i64; 19] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

/// Decodes `m * 10^e`. Callers must keep `|e| <= MAX_EXP`.
#[inline]
pub fn decode(m: i64, e: i16) -> f64 {
    if e >= 0 {
        m as f64 * POW10[e as usize]
    } else {
        m as f64 / POW10[(-e) as usize]
    }
}

#[inline]
fn exact(m: i64, e: i16, v: f64) -> bool {
    m.unsigned_abs() <= MAX_MANTISSA as u64 && decode(m, e).to_bits() == v.to_bits()
}

/// Returns the representation with the largest exponent (fewest mantissa digits), or `None`
/// if `v` has no exact representation in range (NaN, infinities, -0.0, too many digits).
pub fn to_decimal(v: f64) -> Option<(i64, i16)> {
    if !v.is_finite() {
        return None;
    }
    if v == 0.0 {
        // +0.0 only; -0.0 would decode as +0.0.
        return if v.to_bits() == 0 { Some((0, 0)) } else { None };
    }
    let a = v.abs();
    if a < MAX_MANTISSA as f64 && v.fract() == 0.0 {
        // Integer fast path; strip trailing zeros into the exponent.
        let mut m = v as i64;
        let mut e: i16 = 0;
        while m % 10 == 0 && e < MAX_EXP {
            let m2 = m / 10;
            if !exact(m2, e + 1, v) {
                break;
            }
            m = m2;
            e += 1;
        }
        return Some((m, e));
    }
    if a >= MAX_MANTISSA as f64 {
        // Large integral values: try positive exponents.
        for e in 1..=MAX_EXP {
            let m = (v / POW10[e as usize]).round();
            if m.abs() > MAX_MANTISSA as f64 {
                continue;
            }
            let m = m as i64;
            if exact(m, e, v) {
                return Some((m, e));
            }
        }
        return None;
    }
    for k in 1..=MAX_EXP {
        let x = v * POW10[k as usize];
        if x.abs() > MAX_MANTISSA as f64 {
            return None;
        }
        let m = x.round() as i64;
        if exact(m, -k, v) {
            return Some((m, -k));
        }
    }
    None
}

/// Rescales `m * 10^e` to exponent `target <= e`, checking the mantissa bound.
#[inline]
pub fn rescale(m: i64, e: i16, target: i16) -> Option<i64> {
    debug_assert!(target <= e);
    let d = (e - target) as usize;
    if d >= POW10_I64.len() {
        return if m == 0 { Some(0) } else { None };
    }
    let r = m.checked_mul(POW10_I64[d])?;
    if r.unsigned_abs() > MAX_MANTISSA as u64 {
        return None;
    }
    Some(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn known() {
        assert_eq!(to_decimal(0.0), Some((0, 0)));
        assert_eq!(to_decimal(-0.0), None);
        assert_eq!(to_decimal(1.0), Some((1, 0)));
        assert_eq!(to_decimal(1000.0), Some((1, 3)));
        assert_eq!(to_decimal(-1.234), Some((-1234, -3)));
        assert_eq!(to_decimal(0.1), Some((1, -1)));
        assert_eq!(to_decimal(42.5), Some((425, -1)));
        let (m, e) = to_decimal(1e20).unwrap();
        assert_eq!(decode(m, e), 1e20);
        assert!(e > 0);
        assert_eq!(to_decimal(f64::NAN), None);
        assert_eq!(to_decimal(f64::INFINITY), None);
        // 1/3 has a 16-digit shortest representation, which is exact.
        assert_eq!(to_decimal(1.0 / 3.0), Some((3333333333333333, -16)));
        // Values needing more than 2^53 mantissa digits are rejected.
        assert_eq!(to_decimal(std::f64::consts::PI * 1e-10), None);
    }

    proptest! {
        #[test]
        fn always_exact(bits in any::<u64>()) {
            let v = f64::from_bits(bits);
            if let Some((m, e)) = to_decimal(v) {
                prop_assert_eq!(decode(m, e).to_bits(), v.to_bits());
            }
        }

        #[test]
        fn decimals_found(m in -(1i64<<50)..(1i64<<50), k in 0i16..=6) {
            let v = m as f64 / POW10[k as usize];
            let (m2, e2) = to_decimal(v).expect("short decimal must convert");
            prop_assert_eq!(decode(m2, e2).to_bits(), v.to_bits());
        }

        #[test]
        fn rescale_exact(m in -(1i64<<40)..(1i64<<40), e in -10i16..10, d in 0i16..4) {
            let v = decode(m, e);
            if let Some(r) = rescale(m, e, e - d) {
                prop_assert_eq!(decode(r, e - d).to_bits(), v.to_bits());
            }
        }
    }
}
