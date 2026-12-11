//! Byte-oriented XOR float codec (Gorilla-style, aligned to bytes so zstd can work on it).
//!
//! First value: 8 raw bytes. Each later value: `x = bits ^ prev_bits`; control byte 0 if
//! `x == 0`, else `1 + lead*8 + trail` (whole zero bytes on each side) followed by the
//! `8 - lead - trail` significant bytes, most significant first.

use crate::varint::Reader;
use crate::DecodeError;

pub fn encode(vals: &[f64], out: &mut Vec<u8>) {
    let mut prev = 0u64;
    for (i, v) in vals.iter().enumerate() {
        let bits = v.to_bits();
        if i == 0 {
            out.extend_from_slice(&bits.to_le_bytes());
        } else {
            let x = bits ^ prev;
            if x == 0 {
                out.push(0);
            } else {
                let lead = (x.leading_zeros() / 8) as usize;
                let trail = (x.trailing_zeros() / 8) as usize;
                out.push((1 + lead * 8 + trail) as u8);
                let be = x.to_be_bytes();
                out.extend_from_slice(&be[lead..8 - trail]);
            }
        }
        prev = bits;
    }
}

pub fn decode(r: &mut Reader<'_>, n: usize, out: &mut Vec<f64>) -> Result<(), DecodeError> {
    if n == 0 {
        return Ok(());
    }
    let mut prev = r.u64_le()?;
    out.push(f64::from_bits(prev));
    for _ in 1..n {
        let c = r.u8()? as usize;
        if c != 0 {
            let c = c - 1;
            let (lead, trail) = (c / 8, c % 8);
            if lead + trail >= 8 {
                return Err(DecodeError::new("bad xor control byte"));
            }
            let mid = r.bytes(8 - lead - trail)?;
            let mut be = [0u8; 8];
            be[lead..8 - trail].copy_from_slice(mid);
            prev ^= u64::from_be_bytes(be);
        }
        out.push(f64::from_bits(prev));
    }
    Ok(())
}

/// Consumes exactly the bytes [`decode`] reads for `n` values.
pub fn skip(r: &mut Reader<'_>, n: usize) -> Result<(), DecodeError> {
    if n == 0 {
        return Ok(());
    }
    r.bytes(8)?;
    for _ in 1..n {
        let c = r.u8()? as usize;
        if c != 0 {
            let (lead, trail) = ((c - 1) / 8, (c - 1) % 8);
            if lead + trail >= 8 {
                return Err(DecodeError::new("bad xor control byte"));
            }
            r.bytes(8 - lead - trail)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn roundtrip(bits in proptest::collection::vec(any::<u64>(), 0..100)) {
            let vals: Vec<f64> = bits.iter().map(|&b| f64::from_bits(b)).collect();
            let mut buf = Vec::new();
            encode(&vals, &mut buf);
            let mut out = Vec::new();
            let mut r = Reader::new(&buf);
            decode(&mut r, vals.len(), &mut out).unwrap();
            prop_assert!(r.is_empty());
            let got: Vec<u64> = out.iter().map(|v| v.to_bits()).collect();
            prop_assert_eq!(got, bits);
            let mut skipped = Reader::new(&buf);
            skip(&mut skipped, vals.len()).unwrap();
            prop_assert!(skipped.is_empty());
        }
    }
}
