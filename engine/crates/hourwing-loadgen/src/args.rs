//! Minimal `--flag value` / `--flag=value` parser. Unknown or unused flags are an error, so a
//! typo never silently falls back to a default.

use std::collections::BTreeMap;
use std::str::FromStr;

pub struct Args {
    values: BTreeMap<String, String>,
    used: std::cell::RefCell<std::collections::BTreeSet<String>>,
}

impl Args {
    /// `switches` are flags that take no value (`--preload`).
    pub fn parse(raw: &[String], switches: &[&str]) -> Result<Args, String> {
        let mut values = BTreeMap::new();
        let mut i = 0;
        while i < raw.len() {
            let a = &raw[i];
            let Some(body) = a.strip_prefix("--") else {
                return Err(format!("unexpected positional argument {a:?}"));
            };
            let (k, v) = if let Some((k, v)) = body.split_once('=') {
                (k.to_string(), v.to_string())
            } else if switches.contains(&body) {
                (body.to_string(), "true".to_string())
            } else {
                i += 1;
                let Some(v) = raw.get(i) else {
                    return Err(format!("--{body} needs a value"));
                };
                (body.to_string(), v.clone())
            };
            if values.insert(k.clone(), v).is_some() {
                return Err(format!("--{k} given twice"));
            }
            i += 1;
        }
        Ok(Args {
            values,
            used: Default::default(),
        })
    }

    pub fn str(&self, k: &str) -> Option<String> {
        self.used.borrow_mut().insert(k.to_string());
        self.values.get(k).cloned()
    }

    pub fn req_str(&self, k: &str) -> Result<String, String> {
        self.str(k).ok_or_else(|| format!("--{k} is required"))
    }

    pub fn get<T: FromStr>(&self, k: &str) -> Result<Option<T>, String>
    where
        T::Err: std::fmt::Display,
    {
        match self.str(k) {
            None => Ok(None),
            Some(v) => v
                .parse::<T>()
                .map(Some)
                .map_err(|e| format!("--{k}={v}: {e}")),
        }
    }

    pub fn get_or<T: FromStr>(&self, k: &str, default: T) -> Result<T, String>
    where
        T::Err: std::fmt::Display,
    {
        Ok(self.get(k)?.unwrap_or(default))
    }

    pub fn switch(&self, k: &str) -> Result<bool, String> {
        self.get_or(k, false)
    }

    /// Errors if any flag was given but never read by the subcommand.
    pub fn finish(&self) -> Result<(), String> {
        let used = self.used.borrow();
        let unknown: Vec<_> = self
            .values
            .keys()
            .filter(|k| !used.contains(*k))
            .map(|k| format!("--{k}"))
            .collect();
        if unknown.is_empty() {
            Ok(())
        } else {
            Err(format!("unknown flag(s): {}", unknown.join(" ")))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn parses_forms_and_rejects_unknown() {
        let a = Args::parse(
            &v(&["--series", "100", "--seed=7", "--preload"]),
            &["preload"],
        )
        .unwrap();
        assert_eq!(a.get::<u64>("series").unwrap(), Some(100));
        assert_eq!(a.get_or::<u64>("seed", 1).unwrap(), 7);
        assert!(a.switch("preload").unwrap());
        assert!(a.finish().is_ok());
        let b = Args::parse(&v(&["--sereis", "1"]), &[]).unwrap();
        assert_eq!(b.get::<u64>("series").unwrap(), None);
        assert!(b.finish().is_err());
        assert!(Args::parse(&v(&["--x"]), &[]).is_err());
        assert!(Args::parse(&v(&["--x", "1", "--x", "2"]), &[]).is_err());
    }
}
