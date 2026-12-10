use crate::parser::{quote_string, valid_label};
use std::borrow::Borrow;
use std::collections::{btree_map, BTreeMap};
use std::fmt;
use std::ops::{Deref, DerefMut, Index};

/// Stored label names are UTF-8. PromQL can also generate names from arbitrary bytes.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LabelName(Vec<u8>);

impl LabelName {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn listed_in(&self, names: &[String]) -> bool {
        names.iter().any(|name| self == name.as_str())
    }
}

impl PartialEq<str> for LabelName {
    fn eq(&self, other: &str) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Borrow<[u8]> for LabelName {
    fn borrow(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for LabelName {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Label sets compare, sort and hash names by the bytes Prometheus uses for series identity.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Labels(BTreeMap<LabelName, String>);

impl Labels {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, key: String, value: String) -> Option<String> {
        self.insert_raw(key.into_bytes(), value)
    }

    pub fn insert_raw(&mut self, key: Vec<u8>, value: String) -> Option<String> {
        self.0.insert(LabelName(key), value)
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Option<&String> {
        self.0.get(key.as_ref())
    }

    pub fn contains_key(&self, key: impl AsRef<[u8]>) -> bool {
        self.0.contains_key(key.as_ref())
    }

    pub fn remove(&mut self, key: impl AsRef<[u8]>) -> Option<String> {
        self.0.remove(key.as_ref())
    }

    pub(crate) fn project(&self, names: &[String], without: bool) -> Self {
        Self(
            self.iter()
                .filter(|(key, _)| {
                    if without {
                        !crate::metadata_label(key.as_bytes()) && !key.listed_in(names)
                    } else {
                        key.listed_in(names)
                    }
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
    }
}

impl Deref for Labels {
    type Target = BTreeMap<LabelName, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for Labels {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Index<&str> for Labels {
    type Output = String;

    fn index(&self, name: &str) -> &Self::Output {
        &self.0[name.as_bytes()]
    }
}

impl<const N: usize> From<[(String, String); N]> for Labels {
    fn from(pairs: [(String, String); N]) -> Self {
        pairs.into_iter().collect()
    }
}

impl FromIterator<(String, String)> for Labels {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(pairs: I) -> Self {
        Self(
            pairs
                .into_iter()
                .map(|(key, value)| (LabelName(key.into_bytes()), value))
                .collect(),
        )
    }
}

impl IntoIterator for Labels {
    type Item = (LabelName, String);
    type IntoIter = btree_map::IntoIter<LabelName, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Labels {
    type Item = (&'a LabelName, &'a String);
    type IntoIter = btree_map::Iter<'a, LabelName, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl fmt::Display for Labels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;
        for (i, (key, value)) in self.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            match std::str::from_utf8(key.as_bytes()) {
                Ok(name) if valid_label(name) => f.write_str(name)?,
                _ => f.write_str(&quote_string(key.as_bytes()))?,
            }
            write!(f, "={}", quote_string(value.as_bytes()))?;
        }
        f.write_str("}")
    }
}
