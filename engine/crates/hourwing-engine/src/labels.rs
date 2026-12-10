//! Canonical label sets.

use crate::error::{Error, Result};
use xxhash_rust::xxh3::Xxh3;

pub const MAX_LABELS: usize = 512;
pub const MAX_NAME_LEN: usize = 1024;
pub const MAX_VALUE_LEN: usize = 16 * 1024;

/// A borrowed label.
pub type Label<'a> = (&'a [u8], &'a [u8]);

fn valid_name(n: &[u8]) -> bool {
    !n.is_empty() && std::str::from_utf8(n).is_ok()
}

/// Validates and canonicalizes labels in place: drops empty values, sorts by name, rejects
/// duplicates, invalid UTF-8, oversized input and an empty set.
pub fn canonicalize<'a>(labels: &mut Vec<Label<'a>>) -> Result<()> {
    labels.retain(|(_, v)| !v.is_empty());
    if labels.is_empty() {
        return Err(Error::invalid("series without labels"));
    }
    if labels.len() > MAX_LABELS {
        return Err(Error::invalid(format!(
            "series has {} labels, limit {MAX_LABELS}",
            labels.len()
        )));
    }
    if !labels.windows(2).all(|w| w[0].0 < w[1].0) {
        labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
        if let Some(w) = labels.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(Error::invalid(format!(
                "duplicate label name {:?}",
                String::from_utf8_lossy(w[0].0)
            )));
        }
    }
    for (n, v) in labels.iter() {
        if n.len() > MAX_NAME_LEN || !valid_name(n) {
            return Err(Error::invalid(format!(
                "invalid label name {:?}",
                String::from_utf8_lossy(&n[..n.len().min(64)])
            )));
        }
        if v.len() > MAX_VALUE_LEN {
            return Err(Error::invalid(format!(
                "label value longer than {MAX_VALUE_LEN} bytes"
            )));
        }
        if std::str::from_utf8(v).is_err() {
            return Err(Error::invalid("label value must be valid UTF-8"));
        }
    }
    Ok(())
}

/// Canonicalizes a label slice that has no empty values: sorts by name and validates.
pub fn canonicalize_slice(labels: &mut [Label<'_>]) -> Result<()> {
    if labels.is_empty() {
        return Err(Error::invalid("series without labels"));
    }
    if labels.len() > MAX_LABELS {
        return Err(Error::invalid(format!(
            "series has {} labels, limit {MAX_LABELS}",
            labels.len()
        )));
    }
    if !labels.windows(2).all(|w| w[0].0 < w[1].0) {
        labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
        if let Some(w) = labels.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(Error::invalid(format!(
                "duplicate label name {:?}",
                String::from_utf8_lossy(w[0].0)
            )));
        }
    }
    for (n, v) in labels.iter() {
        if n.len() > MAX_NAME_LEN || !valid_name(n) {
            return Err(Error::invalid(format!(
                "invalid label name {:?}",
                String::from_utf8_lossy(&n[..n.len().min(64)])
            )));
        }
        if v.is_empty() || v.len() > MAX_VALUE_LEN {
            return Err(Error::invalid("label value empty or too long"));
        }
        if std::str::from_utf8(v).is_err() {
            return Err(Error::invalid("label value must be valid UTF-8"));
        }
    }
    Ok(())
}

/// Hash of a canonical label set: xxh3-64 of `name 0xFF value 0xFF ...`.
pub fn hash<'a>(labels: impl IntoIterator<Item = Label<'a>>) -> u64 {
    canonical_hasher(labels).digest()
}

/// Routing hash of the same canonical label bytes using xxh3-128.
pub fn hash_128<'a>(labels: impl IntoIterator<Item = Label<'a>>) -> u128 {
    canonical_hasher(labels).digest128()
}

fn canonical_hasher<'a>(labels: impl IntoIterator<Item = Label<'a>>) -> Xxh3 {
    let mut h = Xxh3::new();
    for (n, v) in labels {
        h.update(n);
        h.update(&[0xff]);
        h.update(v);
        h.update(&[0xff]);
    }
    h
}

/// Owned canonical label set.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LabelSet(pub Vec<(Vec<u8>, Vec<u8>)>);

impl LabelSet {
    pub fn from_borrowed(l: &[Label<'_>]) -> Self {
        LabelSet(l.iter().map(|(n, v)| (n.to_vec(), v.to_vec())).collect())
    }
    pub fn borrowed(&self) -> Vec<Label<'_>> {
        self.0.iter().map(|(n, v)| (&n[..], &v[..])).collect()
    }
    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        self.0.iter().find(|(n, _)| n == name).map(|(_, v)| &v[..])
    }
    /// Encodes as `count, (len name, len value)*` varints.
    pub fn encode(&self, out: &mut Vec<u8>) {
        encode_borrowed(&self.borrowed(), out)
    }
}

pub fn encode_borrowed(l: &[Label<'_>], out: &mut Vec<u8>) {
    use hourwing_encoding::varint::put_len_bytes;
    hourwing_encoding::varint::put_uvarint(out, l.len() as u64);
    for (n, v) in l {
        put_len_bytes(out, n);
        put_len_bytes(out, v);
    }
}

pub fn decode<'a>(
    r: &mut hourwing_encoding::varint::Reader<'a>,
    out: &mut Vec<Label<'a>>,
) -> Result<()> {
    out.clear();
    let n = r.uvarint()? as usize;
    if n == 0 || n > MAX_LABELS {
        return Err(Error::corrupt("bad label count"));
    }
    for _ in 0..n {
        let name = r.len_bytes()?;
        let value = r.len_bytes()?;
        out.push((name, value));
    }
    if !out.windows(2).all(|w| w[0].0 < w[1].0) {
        return Err(Error::corrupt("labels not canonical"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical() {
        let mut l: Vec<Label> = vec![
            (b"job", b"a"),
            (b"__name__", b"m"),
            (b"empty", b""),
            (b"inst", b"x"),
        ];
        canonicalize(&mut l).unwrap();
        assert_eq!(
            l,
            vec![
                (&b"__name__"[..], &b"m"[..]),
                (b"inst", b"x"),
                (b"job", b"a")
            ]
        );
        let mut d: Vec<Label> = vec![(b"a", b"1"), (b"a", b"2")];
        assert!(canonicalize(&mut d).is_err());
        let mut utf8: Vec<Label> = vec![(b"1a", b"1"), ("服务.名".as_bytes(), b"x")];
        canonicalize(&mut utf8).unwrap();
        let mut bad: Vec<Label> = vec![(&[0xff], b"1")];
        assert!(canonicalize(&mut bad).is_err());
        let mut none: Vec<Label> = vec![(b"a", b"")];
        assert!(canonicalize(&mut none).is_err());
        let a = hash(l.iter().copied());
        let mut l2: Vec<Label> = vec![(b"inst", b"x"), (b"job", b"a"), (b"__name__", b"m")];
        canonicalize(&mut l2).unwrap();
        assert_eq!(a, hash(l2.iter().copied()));
        // Boundaries are part of the hash.
        assert_ne!(
            hash([(&b"ab"[..], &b"c"[..])]),
            hash([(&b"a"[..], &b"bc"[..])])
        );
        let mut buf = Vec::new();
        encode_borrowed(&l, &mut buf);
        let mut out = Vec::new();
        decode(&mut hourwing_encoding::varint::Reader::new(&buf), &mut out).unwrap();
        assert_eq!(out, l);
    }
}
