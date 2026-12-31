//! Go math compatibility kernels, adapted from Go 1.26.7 (BSD-3-Clause).
//! See GO-MATH-LICENSE. Keep operation order: exact decimal labels expose ulps.
#![allow(clippy::excessive_precision, clippy::approx_constant)]

pub fn min(a: f64, b: f64) -> f64 {
    if a == f64::NEG_INFINITY || b == f64::NEG_INFINITY {
        f64::NEG_INFINITY
    } else if a.is_nan() || b.is_nan() {
        f64::NAN
    } else if a == 0.0 && b == 0.0 {
        f64::from_bits(a.to_bits() | b.to_bits())
    } else {
        a.min(b)
    }
}
pub fn max(a: f64, b: f64) -> f64 {
    -min(-a, -b)
}
fn frexp(mut x: f64) -> (f64, i32) {
    if x == 0.0 || !x.is_finite() {
        return (x, 0);
    }
    let mut e = 0;
    if x.abs() < f64::MIN_POSITIVE {
        x *= (1_u64 << 52) as f64;
        e = -52;
    }
    let bits = x.to_bits();
    e += ((bits >> 52) & 0x7ff) as i32 - 1022;
    (f64::from_bits((bits & !(0x7ff << 52)) | (1022 << 52)), e)
}
fn ldexp(mut x: f64, mut e: i32) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return x;
    }
    if x.abs() < f64::MIN_POSITIVE {
        x *= (1_u64 << 52) as f64;
        e -= 52;
    }
    let bits = x.to_bits();
    e += ((bits >> 52) & 0x7ff) as i32 - 1023;
    if e < -1075 {
        return 0.0_f64.copysign(x);
    }
    if e > 1023 {
        return f64::INFINITY.copysign(x);
    }
    let m = if e < -1022 {
        e += 53;
        1.0 / (1_u64 << 53) as f64
    } else {
        1.0
    };
    m * f64::from_bits((bits & !(0x7ff << 52)) | (((e + 1023) as u64) << 52))
}
fn log(x: f64) -> f64 {
    // Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
    // Developed at SunPro, a Sun Microsystems, Inc. business.
    // Permission to use, copy, modify, and distribute this software is freely
    // granted, provided that this notice is preserved.
    let (mut f, mut k) = frexp(x);
    if f < std::f64::consts::SQRT_2 / 2.0 {
        f *= 2.0;
        k -= 1;
    }
    f -= 1.0;
    let s = f / (2.0 + f);
    let s2 = s * s;
    let s4 = s2 * s2;
    let t1 = s2
        * (6.666666666666735130e-1
            + s4 * (2.857142874366239149e-1
                + s4 * (1.818357216161805012e-1 + s4 * 1.479819860511658591e-1)));
    let t2 = s4
        * (3.999999999940941908e-1 + s4 * (2.222219843214978396e-1 + s4 * 1.531383769920937332e-1));
    let h = 0.5 * f * f;
    k as f64 * 6.93147180369123816490e-1
        - ((h - (s * (h + (t1 + t2)) + k as f64 * 1.90821492927058770002e-10)) - f)
}
// Go contracts multiply-add/sub into FMA on arm64 (FMADDD/FNMSUBD) and uses FMA
// in arm64 Exp; default amd64 builds keep separate multiply and add/sub rounding.
pub(crate) fn madd(a: f64, b: f64, c: f64) -> f64 {
    if cfg!(target_arch = "aarch64") {
        a.mul_add(b, c)
    } else {
        a * b + c
    }
}
fn exp(x: f64) -> f64 {
    if x.is_nan() {
        return x;
    }
    if x > 7.09782712893383973096e2 {
        return f64::INFINITY;
    }
    if x < -7.45133219101941108420e2 {
        return 0.0;
    }
    if x.abs() < f64::from_bits(0x3e30000000000000) {
        return 1.0 + x;
    }
    let k = madd(1.44269504088896338700, x, 0.5_f64.copysign(x)).trunc();
    let hi = madd(-k, 6.93147180369123816490e-1, x);
    let lo = k * 1.90821492927058770002e-10;
    let r = hi - lo;
    let t = r * r;
    let p = madd(t, 4.13813679705723846039e-8, -1.65339022054652515390e-6);
    let p = madd(t, p, 6.61375632143793436117e-5);
    let p = madd(t, p, -2.77777777770155933842e-3);
    let p = madd(t, p, 1.66666666666666657415e-1);
    let c = madd(-t, p, r);
    ldexp(1.0 - ((lo - (r * c) / (2.0 - c)) - hi), k as i32)
}
fn odd(x: f64) -> bool {
    x.abs() < (1_u64 << 53) as f64 && x.fract() == 0.0 && (x as i64 & 1) != 0
}
pub fn pow(x: f64, y: f64) -> f64 {
    if y == 0.0 || x == 1.0 {
        return 1.0;
    }
    if y == 1.0 {
        return x;
    }
    if x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 {
        if y < 0.0 {
            return if x.is_sign_negative() && odd(y) {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
        }
        return if x.is_sign_negative() && odd(y) {
            x
        } else {
            0.0
        };
    }
    if y.is_infinite() {
        return if x == -1.0 {
            1.0
        } else if (x.abs() < 1.0) == y.is_sign_positive() {
            0.0
        } else {
            f64::INFINITY
        };
    }
    if x.is_infinite() {
        return if x.is_sign_negative() {
            pow(1.0 / x, -y)
        } else if y < 0.0 {
            0.0
        } else {
            f64::INFINITY
        };
    }
    if y == 0.5 {
        return x.sqrt();
    }
    if y == -0.5 {
        return 1.0 / x.sqrt();
    }
    let mut yi = y.abs().trunc();
    let mut yf = y.abs().fract();
    if yf != 0.0 && x < 0.0 {
        return f64::NAN;
    }
    if yi >= (1_u64 << 63) as f64 {
        return if x == -1.0 {
            1.0
        } else if (x.abs() < 1.0) == (y > 0.0) {
            0.0
        } else {
            f64::INFINITY
        };
    }
    let (mut a, mut ae) = (1.0, 0);
    if yf != 0.0 {
        if yf > 0.5 {
            yf -= 1.0;
            yi += 1.0;
        }
        a = exp(yf * log(x));
    }
    let (mut x1, mut xe) = frexp(x);
    let mut i = yi as i64;
    while i != 0 {
        if !(-4096..=4096).contains(&xe) {
            ae += xe;
            break;
        }
        if i & 1 == 1 {
            a *= x1;
            ae += xe;
        }
        x1 *= x1;
        xe <<= 1;
        if x1 < 0.5 {
            x1 += x1;
            xe -= 1;
        }
        i >>= 1;
    }
    if y < 0.0 {
        a = 1.0 / a;
        ae = -ae;
    }
    ldexp(a, ae)
}
pub fn modulo(x: f64, y: f64) -> f64 {
    if y == 0.0 || x.is_infinite() || x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    let y = y.abs();
    let (yf, ye) = frexp(y);
    let mut r = x.abs();
    while r >= y {
        let (rf, mut re) = frexp(r);
        if rf < yf {
            re -= 1;
        }
        r -= ldexp(y, re - ye);
    }
    r.copysign(x)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exponent_round_trip() {
        let mut bits = 84017_u64;
        for _ in 0..10_000 {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            let x = f64::from_bits(bits);
            let (f, e) = frexp(x);
            if x.is_finite() {
                assert_eq!(ldexp(f, e).to_bits(), x.to_bits());
            }
        }
    }
    #[test]
    fn special_powers_and_remainders() {
        assert_eq!(pow(-0.0, -3.0), f64::NEG_INFINITY);
        assert_eq!(pow(-2.0, 3.0), -8.0);
        assert_eq!(pow(2.0, 3.0), 8.0);
        assert_eq!(pow(f64::NAN, 0.0), 1.0);
        assert_eq!(pow(-1.0, f64::INFINITY), 1.0);
        assert!(pow(-2.0, 0.1).is_nan());
        for x in [0.0, -0.0, 3.7, -3.7, 1e-310, 1e300] {
            for y in [0.5, -7.1, 1e-310, 1e300, f64::INFINITY] {
                assert_eq!(modulo(x, y).to_bits(), (x % y).to_bits());
            }
        }
    }
}
