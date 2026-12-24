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
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};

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

    /// A nonzero port and, for an IP, a private or loopback address. A name is checked each time
    /// it is resolved.
    pub(crate) fn is_allowed(&self) -> bool {
        self.port() != 0
            && match self {
                Self::Socket(socket) => private(socket.ip()),
                Self::Name(..) => true,
            }
    }

    /// The private and loopback addresses of this peer now, in resolver order.
    pub(crate) async fn resolve(&self) -> io::Result<Vec<SocketAddr>> {
        match self {
            Self::Socket(socket) => Ok(vec![*socket]),
            Self::Name(host, port) => {
                let found = tokio::net::lookup_host((host.as_str(), *port))
                    .await
                    .map_err(|error| {
                        io::Error::new(error.kind(), format!("resolve {host}: {error}"))
                    })?;
                keep_private(host, found)
            }
        }
    }

    /// Connects to the first address of this peer that accepts.
    pub(crate) async fn connect(&self) -> io::Result<TcpStream> {
        let mut last = None;
        for socket in self.resolve().await? {
            match TcpStream::connect(socket).await {
                Ok(stream) => return Ok(stream),
                Err(error) => last = Some(error),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::from(io::ErrorKind::AddrNotAvailable)))
    }

    /// Listens on this address. A name must resolve to an address of this host; until it does,
    /// binding is retried for `patience`.
    pub(crate) async fn bind(&self, patience: Duration) -> io::Result<TcpListener> {
        if let Self::Socket(socket) = self {
            return TcpListener::bind(socket).await;
        }
        let deadline = Instant::now() + patience;
        let mut reported = false;
        loop {
            let error = match self.resolve().await {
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

fn keep_private(
    host: &str,
    found: impl IntoIterator<Item = SocketAddr>,
) -> io::Result<Vec<SocketAddr>> {
    let found: Vec<_> = found.into_iter().collect();
    let allowed: Vec<_> = found
        .iter()
        .copied()
        .filter(|socket| private(socket.ip()))
        .collect();
    if allowed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("{host} resolves to no private or loopback address: {found:?}"),
        ));
    }
    Ok(allowed)
}

pub(crate) fn private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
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
