// SPDX-License-Identifier: Apache-2.0
//! Peer RPC addresses in the cluster manifest: an IP socket, or a DNS name and a port.
//!
//! A name keeps a node reachable when its IP changes, as a Kubernetes StatefulSet pod's does when
//! it is rescheduled. A name is resolved for every new connection and when the node starts
//! listening, and only private or loopback results are used: the rule that applies to an IP
//! written in the manifest.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};

/// Environment variable listing additional comma-separated IPv4/IPv6 CIDR prefixes allowed for
/// peer RPC addresses alongside the built-in private, loopback, and RFC 6598 ranges.
pub const PEER_ALLOWED_CIDRS_ENV: &str = "HOURWING_PEER_ALLOWED_CIDRS";

/// An IPv4 or IPv6 CIDR prefix allowed for peer RPC addresses.
///
/// Prefix length `0` (`0.0.0.0/0`, `::/0`) is always refused fail-closed so a configuration error
/// cannot open peer RPC resolution to arbitrary public IP addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IpCidr {
    V4 {
        network: u32,
        mask: u32,
        prefix_len: u8,
    },
    V6 {
        network: u128,
        mask: u128,
        prefix_len: u8,
    },
}

impl IpCidr {
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (*self, ip) {
            (Self::V4 { network, mask, .. }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == network,
            (Self::V6 { network, mask, .. }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == network,
            _ => false,
        }
    }
}

impl fmt::Display for IpCidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::V4 {
                network,
                prefix_len,
                ..
            } => write!(f, "{}/{prefix_len}", Ipv4Addr::from(network)),
            Self::V6 {
                network,
                prefix_len,
                ..
            } => write!(f, "{}/{prefix_len}", Ipv6Addr::from(network)),
        }
    }
}

impl FromStr for IpCidr {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = |reason: &str| format!("invalid CIDR {text:?}: {reason}");
        if text.is_empty() || text != text.trim() {
            return Err(invalid("must not be empty or have surrounding whitespace"));
        }
        let (ip_str, prefix_str) = text
            .split_once('/')
            .ok_or_else(|| invalid("expected IP/PREFIX notation"))?;
        if prefix_str.is_empty() || !prefix_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid("prefix length must be an unsigned decimal integer"));
        }
        let ip: IpAddr = ip_str
            .parse()
            .map_err(|_| invalid("invalid IPv4 or IPv6 address"))?;
        let prefix_len: u8 = prefix_str
            .parse()
            .map_err(|_| invalid("prefix length out of range"))?;
        match ip {
            IpAddr::V4(v4) => {
                if !(1..=32).contains(&prefix_len) {
                    return Err(invalid(
                        "IPv4 prefix length must be in 1..=32 (0.0.0.0/0 is refused)",
                    ));
                }
                let mask = u32::MAX << (32 - prefix_len);
                Ok(Self::V4 {
                    network: u32::from(v4) & mask,
                    mask,
                    prefix_len,
                })
            }
            IpAddr::V6(v6) => {
                if !(1..=128).contains(&prefix_len) {
                    return Err(invalid(
                        "IPv6 prefix length must be in 1..=128 (::/0 is refused)",
                    ));
                }
                let mask = u128::MAX << (128 - prefix_len);
                Ok(Self::V6 {
                    network: u128::from(v6) & mask,
                    mask,
                    prefix_len,
                })
            }
        }
    }
}

/// Allowed peer IP policy: always accepts Loopback, RFC 1918 private, RFC 6598 CGNAT
/// (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`), plus any explicitly configured CIDR prefixes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerAddrAllowlist {
    extra: Vec<IpCidr>,
}

impl PeerAddrAllowlist {
    pub fn is_empty(&self) -> bool {
        self.extra.is_empty()
    }

    pub fn allows(&self, ip: IpAddr) -> bool {
        private(ip) || self.extra.iter().any(|cidr| cidr.contains(ip))
    }

    pub fn from_config_and_env(
        config_cidrs: &[String],
        env_spec: Option<&str>,
    ) -> Result<Self, String> {
        let mut extra = Vec::with_capacity(config_cidrs.len());
        for raw in config_cidrs {
            let cidr: IpCidr = raw
                .parse()
                .map_err(|err| format!("invalid peer_allowed_cidrs entry: {err}"))?;
            if !extra.contains(&cidr) {
                extra.push(cidr);
            }
        }
        if let Some(raw_env) = env_spec.filter(|s| !s.is_empty()) {
            for item in raw_env.split(',') {
                let trimmed = item.trim();
                if trimmed.is_empty() {
                    return Err(format!(
                        "invalid {PEER_ALLOWED_CIDRS_ENV} {raw_env:?}: empty CIDR entry"
                    ));
                }
                let cidr: IpCidr = trimmed
                    .parse()
                    .map_err(|err| format!("invalid {PEER_ALLOWED_CIDRS_ENV}: {err}"))?;
                if !extra.contains(&cidr) {
                    extra.push(cidr);
                }
            }
        }
        Ok(Self { extra })
    }

    pub fn from_manifest_and_process_env(config_cidrs: &[String]) -> Result<Self, String> {
        let env_spec = match std::env::var_os(PEER_ALLOWED_CIDRS_ENV) {
            None => None,
            Some(raw) => {
                let text = raw.into_string().map_err(|_| {
                    format!("invalid {PEER_ALLOWED_CIDRS_ENV}: value is not valid UTF-8")
                })?;
                if text.is_empty() {
                    None
                } else {
                    Some(text)
                }
            }
        };
        Self::from_config_and_env(config_cidrs, env_spec.as_deref())
    }

    pub fn from_process_env() -> Result<Self, String> {
        Self::from_manifest_and_process_env(&[])
    }
}

/// How long a starting node waits for its own name to resolve to an address of its host, which
/// covers the DNS record of a new pod and a cached record of the pod it replaces.
pub(crate) const BIND_PATIENCE: Duration = Duration::from_secs(60);
const BIND_RETRY: Duration = Duration::from_millis(500);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum PeerAddr {
    Socket(SocketAddr),
    /// A lowercase DNS name and a port.
    Name(String, u16),
}

impl PeerAddr {
    pub(crate) fn port(&self) -> u16 {
        match self {
            Self::Socket(socket) => socket.port(),
            Self::Name(_, port) => *port,
        }
    }

    /// A nonzero port and, for an IP, an address permitted by the default private/loopback/CGNAT
    /// policy. A name is checked each time it is resolved.
    #[cfg(test)]
    pub(crate) fn is_allowed(&self) -> bool {
        self.is_allowed_with(&PeerAddrAllowlist::default())
    }

    /// A nonzero port and, for an IP, an address permitted by `allowlist`. A name is checked each
    /// time it is resolved.
    pub(crate) fn is_allowed_with(&self, allowlist: &PeerAddrAllowlist) -> bool {
        self.port() != 0
            && match self {
                Self::Socket(socket) => allowlist.allows(socket.ip()),
                Self::Name(..) => true,
            }
    }

    /// The allowed addresses of this peer now, in resolver order.
    pub(crate) async fn resolve_with(
        &self,
        allowlist: &PeerAddrAllowlist,
    ) -> io::Result<Vec<SocketAddr>> {
        match self {
            Self::Socket(socket) => Ok(vec![*socket]),
            Self::Name(host, port) => {
                let found = tokio::net::lookup_host((host.as_str(), *port))
                    .await
                    .map_err(|error| {
                        io::Error::new(error.kind(), format!("resolve {host}: {error}"))
                    })?;
                keep_allowed(host, found, allowlist)
            }
        }
    }

    /// Connects to the first address of this peer that accepts under the default allowlist.
    #[cfg(test)]
    pub(crate) async fn connect(&self) -> io::Result<TcpStream> {
        self.connect_with(&PeerAddrAllowlist::default()).await
    }

    /// Connects to the first allowed address of this peer that accepts.
    pub(crate) async fn connect_with(
        &self,
        allowlist: &PeerAddrAllowlist,
    ) -> io::Result<TcpStream> {
        let mut last = None;
        for socket in self.resolve_with(allowlist).await? {
            match TcpStream::connect(socket).await {
                Ok(stream) => return Ok(stream),
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::from(io::ErrorKind::AddrNotAvailable)))
    }

    /// Listens on this address under the default allowlist.
    #[cfg(test)]
    pub(crate) async fn bind(&self, patience: Duration) -> io::Result<TcpListener> {
        self.bind_with(patience, &PeerAddrAllowlist::default())
            .await
    }

    /// Listens on this address. A name must resolve to an allowed address of this host; until it
    /// does, binding is retried for `patience`.
    pub(crate) async fn bind_with(
        &self,
        patience: Duration,
        allowlist: &PeerAddrAllowlist,
    ) -> io::Result<TcpListener> {
        if let Self::Socket(socket) = self {
            return TcpListener::bind(socket).await;
        }
        let deadline = Instant::now() + patience;
        let mut reported = false;
        loop {
            let error = match self.resolve_with(allowlist).await {
                Ok(sockets) => {
                    let mut last = io::Error::from(io::ErrorKind::AddrNotAvailable);
                    for socket in sockets {
                        match TcpListener::bind(socket).await {
                            Ok(listener) => return Ok(listener),
                            Err(error) => last = error,
                        }
                    }
                    last
                }
                Err(error) => error,
            };
            if Instant::now() >= deadline {
                return Err(error);
            }
            if !reported {
                tracing::warn!(peer = %self, %error, "waiting for the peer address to resolve to this host");
                reported = true;
            }
            tokio::time::sleep(BIND_RETRY).await;
        }
    }
}

#[cfg(test)]
fn keep_private(
    host: &str,
    found: impl IntoIterator<Item = SocketAddr>,
) -> io::Result<Vec<SocketAddr>> {
    keep_allowed(host, found, &PeerAddrAllowlist::default())
}

fn keep_allowed(
    host: &str,
    found: impl IntoIterator<Item = SocketAddr>,
    allowlist: &PeerAddrAllowlist,
) -> io::Result<Vec<SocketAddr>> {
    let found: Vec<_> = found.into_iter().collect();
    let allowed: Vec<_> = found
        .iter()
        .copied()
        .filter(|socket| allowlist.allows(socket.ip()))
        .collect();
    if allowed.is_empty() {
        let message = if allowlist.is_empty() {
            format!("{host} resolves to no private or loopback address: {found:?}")
        } else {
            format!(
                "{host} resolves to no private, loopback, or configured CIDR address: {found:?}"
            )
        };
        return Err(io::Error::new(io::ErrorKind::AddrNotAvailable, message));
    }
    Ok(allowed)
}

/// RFC 6598 Shared Address Space (CGNAT, `100.64.0.0/10`), used by EKS/ACK/TKE/Tailscale pods.
fn is_rfc6598_cgnat(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    a == 100 && (b & 0b1100_0000) == 64
}

pub(crate) fn private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private() || is_rfc6598_cgnat(ip),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

/// RFC 1123 host name: dot-separated labels of letters, digits and inner hyphens, with a last
/// label that is not all digits so that a mistyped IP is not taken for a name.
fn is_host_name(host: &str) -> bool {
    host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
        && host
            .rsplit('.')
            .next()
            .is_some_and(|last| !last.bytes().all(|b| b.is_ascii_digit()))
}

impl From<SocketAddr> for PeerAddr {
    fn from(socket: SocketAddr) -> Self {
        Self::Socket(socket)
    }
}

impl PartialEq<SocketAddr> for PeerAddr {
    fn eq(&self, socket: &SocketAddr) -> bool {
        matches!(self, Self::Socket(own) if own == socket)
    }
}

impl FromStr for PeerAddr {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if let Ok(socket) = text.parse() {
            return Ok(Self::Socket(socket));
        }
        let invalid = || format!("peer address {text:?} is neither IP:port nor host:port");
        let (host, port) = text.rsplit_once(':').ok_or_else(invalid)?;
        let port = port.parse().map_err(|_| invalid())?;
        if !is_host_name(host) {
            return Err(invalid());
        }
        Ok(Self::Name(host.to_ascii_lowercase(), port))
    }
}

impl fmt::Display for PeerAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Socket(socket) => socket.fmt(f),
            Self::Name(host, port) => write!(f, "{host}:{port}"),
        }
    }
}

impl Serialize for PeerAddr {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for PeerAddr {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = std::borrow::Cow::<str>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<PeerAddr, String> {
        text.parse()
    }

    #[test]
    fn sockets_and_names_round_trip_and_ips_keep_their_serialized_form() {
        for text in ["10.0.0.1:9301", "[fd00::1]:9301", "127.0.0.1:1"] {
            let socket: SocketAddr = text.parse().unwrap();
            let addr = parse(text).unwrap();
            assert_eq!(addr, PeerAddr::Socket(socket));
            assert_eq!(addr, socket);
            // Disks that recorded a SocketAddr manifest reopen with an identical identity.
            assert_eq!(
                serde_json::to_string(&addr).unwrap(),
                serde_json::to_string(&socket).unwrap()
            );
        }
        let name = parse("Hourwing-1.Hourwing-Peers.default.svc.cluster.local:9301").unwrap();
        assert_eq!(
            name,
            PeerAddr::Name(
                "hourwing-1.hourwing-peers.default.svc.cluster.local".into(),
                9301
            )
        );
        let json = serde_json::to_string(&name).unwrap();
        assert_eq!(
            json,
            "\"hourwing-1.hourwing-peers.default.svc.cluster.local:9301\""
        );
        assert_eq!(serde_json::from_str::<PeerAddr>(&json).unwrap(), name);
        assert_ne!(name, "127.0.0.1:9301".parse::<SocketAddr>().unwrap());
        assert_eq!(parse("localhost:7").unwrap().port(), 7);
    }

    #[test]
    fn malformed_names_are_refused() {
        let long_label = format!("{}.example:1", "a".repeat(64));
        let long_name = format!("{}.example:1", vec!["a".repeat(60); 5].join("."));
        for text in [
            "host",
            "host:",
            ":80",
            "host:65536",
            "-bad.example:1",
            "bad-.example:1",
            "a..b:1",
            "under_score.example:1",
            "1.2.3.4.5:80",
            "10.0.0.256:80",
            "fd00::1:80",
            "host.example.:1",
            long_label.as_str(),
            long_name.as_str(),
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        assert!(serde_json::from_str::<PeerAddr>("\"bad host:1\"").is_err());
    }

    #[test]
    fn only_private_and_loopback_addresses_are_allowed() {
        for (text, allowed) in [
            ("10.1.2.3:9301", true),
            ("192.168.0.1:9301", true),
            ("[::1]:9301", true),
            ("[fd12::1]:9301", true),
            ("8.8.8.8:9301", false),
            ("[2001:db8::1]:9301", false),
            ("10.1.2.3:0", false),
            ("node.example:0", false),
            ("node.example:9301", true),
        ] {
            assert_eq!(parse(text).unwrap().is_allowed(), allowed, "{text}");
        }
        let public: SocketAddr = "8.8.8.8:1".parse().unwrap();
        let local: SocketAddr = "10.0.0.7:1".parse().unwrap();
        assert_eq!(keep_private("mixed", [public, local]).unwrap(), [local]);
        let refused = keep_private("public", [public]).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrNotAvailable);
        assert!(refused
            .to_string()
            .contains("public resolves to no private"));
    }

    #[test]
    fn rfc6598_cgnat_is_allowed_by_default_while_non_private_ranges_remain_refused() {
        for (text, allowed) in [
            ("100.64.0.0:9301", true),
            ("100.64.0.1:9301", true),
            ("100.100.200.3:9301", true),
            ("100.127.255.255:9301", true),
            ("100.63.255.255:9301", false),
            ("100.128.0.0:9301", false),
            ("21.196.213.193:9301", false),
            ("8.8.8.8:9301", false),
        ] {
            assert_eq!(parse(text).unwrap().is_allowed(), allowed, "{text}");
        }
        let public: SocketAddr = "8.8.8.8:9301".parse().unwrap();
        let vpc21: SocketAddr = "21.196.213.193:9301".parse().unwrap();
        let cgnat: SocketAddr = "100.64.12.34:9301".parse().unwrap();
        assert_eq!(
            keep_private("cgnat-pod", [public, vpc21, cgnat]).unwrap(),
            [cgnat]
        );
        assert!(keep_private("vpc21-default", [vpc21]).is_err());
    }

    #[test]
    fn custom_allowlist_permits_configured_cidrs_and_refuses_public_and_invalid() {
        let allowlist = PeerAddrAllowlist::from_config_and_env(
            &["21.0.0.0/8".to_owned()],
            Some("2001:db8:abcd::/48, 30.10.0.0/16"),
        )
        .unwrap();
        let vpc21: SocketAddr = "21.196.213.193:9301".parse().unwrap();
        let vpc30: SocketAddr = "30.10.5.7:9301".parse().unwrap();
        let v6_ok: SocketAddr = "[2001:db8:abcd::42]:9301".parse().unwrap();
        let v6_no: SocketAddr = "[2001:db8:ffff::1]:9301".parse().unwrap();
        let public: SocketAddr = "8.8.8.8:9301".parse().unwrap();

        assert!(PeerAddr::Socket(vpc21).is_allowed_with(&allowlist));
        assert!(PeerAddr::Socket(vpc30).is_allowed_with(&allowlist));
        assert!(PeerAddr::Socket(v6_ok).is_allowed_with(&allowlist));
        assert!(!PeerAddr::Socket(v6_no).is_allowed_with(&allowlist));
        assert!(!PeerAddr::Socket(public).is_allowed_with(&allowlist));
        assert_eq!(
            keep_allowed("tke-pod", [public, v6_no, vpc21, v6_ok], &allowlist).unwrap(),
            [vpc21, v6_ok]
        );
        assert!(keep_allowed("public-only", [public, v6_no], &allowlist).is_err());

        // Single-host /32 and /128 CIDRs match only their exact address.
        let single =
            PeerAddrAllowlist::from_config_and_env(&["21.196.213.193/32".to_owned()], None)
                .unwrap();
        assert!(single.allows("21.196.213.193".parse().unwrap()));
        assert!(!single.allows("21.196.213.194".parse().unwrap()));

        // Invalid env entries fail closed.
        for bad_env in [
            " ",
            "21.0.0.0/8,",
            ",21.0.0.0/8",
            "21.0.0.0/8,,30.0.0.0/8",
            "21.0.0.0/0",
            "21.0.0.0/33",
            "::/0",
            "2001:db8::/129",
            "not-a-cidr",
        ] {
            assert!(
                PeerAddrAllowlist::from_config_and_env(&[], Some(bad_env)).is_err(),
                "{bad_env:?}"
            );
        }
        // Empty env string is treated as unset.
        assert!(PeerAddrAllowlist::from_config_and_env(&[], Some(""))
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_name_binds_on_this_host_and_accepts_connections() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = parse(&format!("localhost:{port}")).unwrap();
        let listener = addr.bind(Duration::ZERO).await.unwrap();
        assert!(listener.local_addr().unwrap().ip().is_loopback());
        let accept = tokio::spawn(async move { listener.accept().await.map(|_| ()) });
        addr.connect().await.unwrap();
        accept.await.unwrap().unwrap();
        let missing = parse("missing.invalid:1").unwrap();
        assert!(missing.bind(Duration::ZERO).await.is_err());
        assert!(missing.connect().await.is_err());
    }
}
