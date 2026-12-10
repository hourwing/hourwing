//! Fixed topology and per-member peer credentials.

use hourwing::cluster_store::{ClusterConfig, Member};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;

pub(super) const MEMBERS: [Member; 3] = [Member::A, Member::B, Member::C];

pub(super) fn index(member: Member) -> usize {
    match member {
        Member::A => 0,
        Member::B => 1,
        Member::C => 2,
    }
}

fn name(member: Member) -> &'static str {
    ["A", "B", "C"][index(member)]
}

pub(super) fn parse_member(value: &str) -> Result<Member, String> {
    match value {
        "A" => Ok(Member::A),
        "B" => Ok(Member::B),
        "C" => Ok(Member::C),
        _ => Err("cluster node must be A, B, or C".into()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    cluster_id: String,
    members: BTreeMap<String, SocketAddr>,
    peer_keys: BTreeMap<String, String>,
}

pub(super) struct Config {
    pub member: Member,
    pub topology: [u8; 32],
    addresses: [SocketAddr; 3],
    keys: [Option<[u8; 32]>; 3],
}

impl Config {
    pub fn load(file: &Path, member: Member) -> Result<Self, String> {
        let mut json = Vec::new();
        File::open(file)
            .and_then(|file| file.take(16_385).read_to_end(&mut json))
            .map_err(|error| format!("read cluster config {}: {error}", file.display()))?;
        if json.len() > 16_384 {
            return Err("cluster config exceeds 16 KiB".into());
        }
        let config: FileConfig = serde_json::from_slice(&json)
            .map_err(|error| format!("invalid cluster config JSON: {error}"))?;
        if config.cluster_id.is_empty()
            || config.cluster_id.len() > 128
            || !config
                .cluster_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err("cluster_id must be 1 to 128 letters, digits, or ._-".into());
        }

        let address = |member| {
            let address = config
                .members
                .get(name(member))
                .copied()
                .ok_or_else(|| format!("missing member address {}", name(member)))?;
            let private = match address.ip() {
                IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
                IpAddr::V6(ip) => ip.is_loopback() || ip.octets()[0] & 0xfe == 0xfc,
            };
            if !private || address.port() == 0 {
                return Err(format!(
                    "member {address} must be a private or loopback socket"
                ));
            }
            Ok(address)
        };
        let addresses = [
            address(Member::A)?,
            address(Member::B)?,
            address(Member::C)?,
        ];
        if config.members.len() != 3
            || addresses[0] == addresses[1]
            || addresses[0] == addresses[2]
            || addresses[1] == addresses[2]
        {
            return Err("expected exactly three distinct member sockets A, B, C".into());
        }

        let mut keys = [None; 3];
        if config.peer_keys.len() != 2 {
            return Err("expected exactly two peer keys for the other members".into());
        }
        for peer in MEMBERS.into_iter().filter(|peer| *peer != member) {
            let key = config
                .peer_keys
                .get(name(peer))
                .and_then(|key| decode_key(key))
                .ok_or_else(|| format!("invalid or missing pair key for {}", name(peer)))?;
            if keys.contains(&Some(key)) {
                return Err("pair keys must differ".into());
            }
            keys[index(peer)] = Some(key);
        }

        let mut digest = Sha256::new();
        digest.update(b"hourwing fixed cluster topology v1\0");
        digest.update(config.cluster_id.as_bytes());
        for address in addresses {
            digest.update(b"\0");
            digest.update(address.to_string());
        }
        Ok(Self {
            member,
            topology: digest.finalize().into(),
            addresses,
            keys,
        })
    }

    pub fn address(&self, member: Member) -> SocketAddr {
        self.addresses[index(member)]
    }

    pub fn key(&self, peer: Member) -> Option<&[u8; 32]> {
        self.keys[index(peer)].as_ref()
    }

    pub fn storage(&self) -> ClusterConfig {
        ClusterConfig::for_topology(self.topology, self.member)
    }
}

fn decode_key(key: &str) -> Option<[u8; 32]> {
    if key.len() != 64
        || !key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut bytes = [0; 32];
    for (target, pair) in bytes.iter_mut().zip(key.as_bytes().chunks_exact(2)) {
        *target = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    (bytes != [0; 32]).then_some(bytes)
}
