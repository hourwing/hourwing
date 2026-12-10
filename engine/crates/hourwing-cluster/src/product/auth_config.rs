// SPDX-License-Identifier: Apache-2.0
use hourwing_router::{AccessMode, AuthPolicy, RouteKey, ScopeGrant, TokenPrincipal};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    bearer: String,
    principal: String,
    grants: Vec<Grant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    route: String,
    access: Access,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Access {
    Read,
    Write,
    ReadWrite,
}

pub(super) fn load(
    strict: bool,
    file: Option<PathBuf>,
    manifest: &Path,
) -> Result<AuthPolicy, String> {
    match (strict, file) {
        (false, None) => Ok(AuthPolicy::relaxed()),
        (false, Some(_)) => Err("auth_tokens_file requires require_route_key=true".into()),
        (true, None) => Err("strict mode requires auth_tokens_file".into()),
        (true, Some(file)) => {
            let path = manifest.parent().unwrap_or(Path::new(".")).join(file);
            let bytes = std::fs::read(path).map_err(|e| format!("read auth_tokens_file: {e}"))?;
            // Deserializer errors may echo the offending value, which can be a secret.
            let entries: Vec<Credential> = serde_json::from_slice(&bytes)
                .map_err(|_| "invalid auth_tokens_file format".to_owned())?;
            if entries.is_empty() {
                return Err("auth_tokens_file has no credentials".into());
            }
            let mut policy = AuthPolicy::strict();
            let mut seen = BTreeSet::new();
            for entry in entries {
                if entry.bearer.is_empty()
                    || !entry.bearer.bytes().all(|b| b.is_ascii_graphic())
                    || entry.principal.trim().is_empty()
                    || entry.grants.is_empty()
                    || !seen.insert(entry.bearer.clone())
                {
                    return Err("invalid or duplicate authorization credential".into());
                }
                let mut grants = Vec::new();
                for grant in entry.grants {
                    let access = match grant.access {
                        Access::Read => AccessMode::Read,
                        Access::Write => AccessMode::Write,
                        Access::ReadWrite => AccessMode::ReadWrite,
                    };
                    grants.push(if grant.route == "*" {
                        ScopeGrant::PlatformAdmin { access }
                    } else if let Some(ns) = grant.route.strip_suffix(":*") {
                        ScopeGrant::namespace_wildcard(ns, access).map_err(|e| e.to_string())?
                    } else {
                        ScopeGrant::Exact {
                            key: RouteKey::parse_user_key(&grant.route)
                                .map_err(|e| e.to_string())?,
                            access,
                        }
                    });
                }
                policy.register_token(entry.bearer, TokenPrincipal::new(entry.principal, grants));
            }
            Ok(policy)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_config_requires_valid_credentials_without_echoing_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("cluster.json");
        let file = PathBuf::from("tokens.json");
        assert!(load(true, None, &manifest).is_err());
        assert!(load(true, Some(file.clone()), &manifest).is_err());
        assert!(load(false, Some(file.clone()), &manifest).is_err());
        for data in [
            r#"["secret-test"]"#,
            r#"[{"bearer":"secret-test","principal":"p","grants":[]}]"#,
            r#"[{"bearer":"secret-test","principal":"p","grants":[{"route":"x","access":"secret-test"}]}]"#,
        ] {
            std::fs::write(dir.path().join(&file), data).unwrap();
            let error = load(true, Some(file.clone()), &manifest).unwrap_err();
            assert!(!error.contains("secret-test"));
        }
    }
}
