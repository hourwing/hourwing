// SPDX-License-Identifier: Apache-2.0
//! Mutual TLS identities for peer RPC.
//!
//! One private CA per cluster signs a certificate for each storage node (`node-<id>.hourwing`,
//! usable as server and client) and one certificate shared by gateways (`gateway.hourwing`,
//! client only). Peers prove who they are with these certificates, so request frames carry no
//! secret and no claimed sender.

use crate::product::{MAX_STORAGE_NODES, VOTERS};
use rcgen::{
    date_time_ymd, BasicConstraints, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
    PKCS_ECDSA_P256_SHA256,
};
use rustls::client::danger::ServerCertVerifier;
use rustls::client::{verify_server_name, Resumption, WebPkiServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const CA_FILE: &str = "ca.pem";
pub(crate) const CERT_FILE: &str = "cert.pem";
pub(crate) const KEY_FILE: &str = "key.pem";
const CA_KEY_FILE: &str = "ca.key";
const CA_COMMON_NAME: &str = "Hourwing cluster CA";
const CA_LIFETIME: Duration = Duration::from_secs(10 * 365 * 86_400);
const LEAF_LIFETIME: Duration = Duration::from_secs(5 * 365 * 86_400);
const CLOCK_SKEW: Duration = Duration::from_secs(3_600);

fn identities(nodes: &[u64]) -> impl Iterator<Item = PeerIdentity> + '_ {
    nodes
        .iter()
        .copied()
        .map(PeerIdentity::Node)
        .chain([PeerIdentity::Gateway])
}

/// Identity that a peer proves with its certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeerIdentity {
    Node(u64),
    Gateway,
}

impl PeerIdentity {
    fn dns_name(self) -> String {
        match self {
            Self::Node(id) => format!("node-{id}.hourwing"),
            Self::Gateway => "gateway.hourwing".into(),
        }
    }

    fn dir_name(self) -> String {
        match self {
            Self::Node(id) => format!("node-{id}"),
            Self::Gateway => "gateway".into(),
        }
    }

    pub(crate) fn server_name(self) -> io::Result<ServerName<'static>> {
        ServerName::try_from(self.dns_name())
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))
    }
}

/// TLS 1.3 client and server configuration for one process, both pinned to the cluster CA.
pub(crate) struct PeerTls {
    pub(crate) client: Arc<ClientConfig>,
    pub(crate) acceptor: tokio_rustls::TlsAcceptor,
}

impl PeerTls {
    /// Loads `ca.pem`, `cert.pem` and `key.pem` from `dir`. Fails unless the certificate chains to
    /// the CA and names exactly `identity` among the gateway and `nodes`.
    pub(crate) fn load(dir: &Path, identity: PeerIdentity, nodes: &[u64]) -> Result<Self, String> {
        let path = |file: &str| dir.join(file);
        warn_if_shared(&path(KEY_FILE));
        let read_err = |file: &str, err: rustls::pki_types::pem::Error| {
            format!("read peer TLS {}: {err}", path(file).display())
        };
        let ca = CertificateDer::from_pem_file(path(CA_FILE)).map_err(|e| read_err(CA_FILE, e))?;
        let chain = CertificateDer::pem_file_iter(path(CERT_FILE))
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| read_err(CERT_FILE, e))?;
        let key =
            PrivateKeyDer::from_pem_file(path(KEY_FILE)).map_err(|e| read_err(KEY_FILE, e))?;
        Self::new(ca, chain, key, identity, nodes)
            .map_err(|err| format!("peer TLS in {}: {err}", dir.display()))
    }

    fn new(
        ca: CertificateDer<'static>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        identity: PeerIdentity,
        nodes: &[u64],
    ) -> Result<Self, String> {
        let provider = crypto_provider();
        let mut roots = RootCertStore::empty();
        roots
            .add(ca.clone())
            .map_err(|err| format!("CA certificate: {err}"))?;
        let roots = Arc::new(roots);
        let (leaf, intermediates) = chain
            .split_first()
            .ok_or("certificate file holds no certificate")?;
        let now = UnixTime::now();
        let client_verifier =
            WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
                .build()
                .map_err(|err| err.to_string())?;
        client_verifier
            .verify_client_cert(leaf, intermediates, now)
            .map_err(|err| format!("certificate is not a client certificate of this CA: {err}"))?;
        if identify(leaf, nodes) != Some(identity) {
            return Err(format!(
                "certificate must name exactly {} among the cluster identities",
                identity.dns_name()
            ));
        }
        if let PeerIdentity::Node(_) = identity {
            WebPkiServerVerifier::builder_with_provider(roots.clone(), provider.clone())
                .build()
                .map_err(|err| err.to_string())?
                .verify_server_cert(
                    leaf,
                    intermediates,
                    &identity.server_name().map_err(|err| err.to_string())?,
                    &[],
                    now,
                )
                .map_err(|err| format!("certificate is not a server certificate: {err}"))?;
        }
        let tls13 = [&rustls::version::TLS13];
        let mut client = ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&tls13)
            .map_err(|err| err.to_string())?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain.clone(), key.clone_key())
            .map_err(|err| format!("private key: {err}"))?;
        client.resumption = Resumption::disabled();
        let mut server = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&tls13)
            .map_err(|err| err.to_string())?
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(chain, key)
            .map_err(|err| format!("private key: {err}"))?;
        // Peer connections are long-lived and never resume, so tickets would only add bytes.
        server.send_tls13_tickets = 0;
        Ok(Self {
            client: Arc::new(client),
            acceptor: Arc::new(server).into(),
        })
    }
}

/// The *ring* provider: X25519 or P-256 key exchange, AES-GCM or ChaCha20-Poly1305, and ECDSA.
///
/// rustls deprecates this provider because *ring* has no post-quantum key exchange. It keeps the
/// build free of a C crypto library; peer links stay on private networks.
#[allow(deprecated)]
pub(crate) fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Returns the single identity among the gateway and `nodes` that a CA-verified certificate names.
pub(crate) fn identify(cert: &CertificateDer<'_>, nodes: &[u64]) -> Option<PeerIdentity> {
    let parsed = ParsedCertificate::try_from(cert).ok()?;
    let mut found = None;
    let candidates = std::iter::once(PeerIdentity::Gateway)
        .chain(nodes.iter().map(|&id| PeerIdentity::Node(id)));
    for candidate in candidates {
        if verify_server_name(&parsed, &candidate.server_name().ok()?).is_ok()
            && found.replace(candidate).is_some()
        {
            return None;
        }
    }
    found
}

fn warn_if_shared(key: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = std::fs::metadata(key) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                tracing::warn!(
                    key = %key.display(),
                    mode = format_args!("{mode:04o}"),
                    "peer TLS key is readable by group or others; run chmod 0600"
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = key;
}

/// Creates peer TLS material under `out`: `ca.pem` and `ca.key`, then one directory per identity
/// (`node-1` to `node-3` and `gateway`) holding `ca.pem`, `cert.pem` and `key.pem`.
///
/// Existing files are never overwritten. A missing identity directory is issued from the existing
/// CA, which is how a node certificate is rotated. Returns the directories it created.
pub fn create_peer_certificates(out: &Path) -> Result<Vec<PathBuf>, String> {
    create_peer_certificates_for_nodes(out, VOTERS.len())
}

/// Issue identities for a fresh, fixed-size storage cluster using the same CA on repeat calls:
/// one node in single-node mode, or three to six.
pub fn create_peer_certificates_for_nodes(
    out: &Path,
    count: usize,
) -> Result<Vec<PathBuf>, String> {
    if count != 1 && !(VOTERS.len()..=MAX_STORAGE_NODES).contains(&count) {
        return Err(format!(
            "storage node count must be 1 (single-node mode) or in 3..={MAX_STORAGE_NODES}"
        ));
    }
    let nodes: Vec<_> = (1..=count as u64).collect();
    create_private_dir(out, true)?;
    let ca_path = out.join(CA_FILE);
    let ca_key_path = out.join(CA_KEY_FILE);
    let (ca_pem, ca_key) = match std::fs::read_to_string(&ca_key_path) {
        Ok(key_pem) => {
            let key = KeyPair::from_pem(&key_pem).map_err(|err| format!("parse CA key: {err}"))?;
            let ca_pem = std::fs::read_to_string(&ca_path)
                .map_err(|err| format!("read {}: {err}", ca_path.display()))?;
            (ca_pem, key)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if ca_path.exists() {
                return Err(format!(
                    "{} exists without {CA_KEY_FILE}; issue certificates with the tool that created it",
                    ca_path.display()
                ));
            }
            let key = new_key()?;
            let ca = ca_params()
                .self_signed(&key)
                .map_err(|err| format!("create CA: {err}"))?;
            write_new(&ca_key_path, key.serialize_pem().as_bytes(), 0o600)?;
            write_new(&ca_path, ca.pem().as_bytes(), 0o644)?;
            (ca.pem(), key)
        }
        Err(err) => return Err(format!("read {}: {err}", ca_key_path.display())),
    };
    let ca_der = CertificateDer::from_pem_slice(ca_pem.as_bytes())
        .map_err(|err| format!("parse {}: {err}", ca_path.display()))?;
    let issuer = Issuer::new(ca_params(), ca_key);
    let mut created = Vec::new();
    for identity in identities(&nodes) {
        let dir = out.join(identity.dir_name());
        if dir.exists() {
            continue;
        }
        let (cert, key) = issue(identity, &issuer)?;
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
        PeerTls::new(
            ca_der.clone(),
            vec![cert.der().clone()],
            key_der,
            identity,
            &nodes,
        )
        .map_err(|err| format!("issued {} does not verify: {err}", identity.dns_name()))?;
        // Publish each identity directory whole so an interrupted run can simply be repeated.
        let staging = out.join(format!(".{}.tmp", identity.dir_name()));
        if staging.exists() {
            std::fs::remove_dir_all(&staging)
                .map_err(|err| format!("remove {}: {err}", staging.display()))?;
        }
        create_private_dir(&staging, false)?;
        write_new(&staging.join(CA_FILE), ca_pem.as_bytes(), 0o644)?;
        write_new(&staging.join(CERT_FILE), cert.pem().as_bytes(), 0o644)?;
        write_new(
            &staging.join(KEY_FILE),
            key.serialize_pem().as_bytes(),
            0o600,
        )?;
        std::fs::rename(&staging, &dir)
            .map_err(|err| format!("publish {}: {err}", dir.display()))?;
        created.push(dir);
    }
    Ok(created)
}

fn new_key() -> Result<KeyPair, String> {
    KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).map_err(|err| format!("generate key: {err}"))
}

fn issue(
    identity: PeerIdentity,
    issuer: &Issuer<'_, KeyPair>,
) -> Result<(rcgen::Certificate, KeyPair), String> {
    let key = new_key()?;
    let cert = leaf_params(identity)?
        .signed_by(&key, issuer)
        .map_err(|err| format!("issue {}: {err}", identity.dns_name()))?;
    Ok((cert, key))
}

fn validity(params: &mut CertificateParams, lifetime: Duration) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let epoch = date_time_ymd(1970, 1, 1);
    params.not_before = epoch + now.saturating_sub(CLOCK_SKEW);
    params.not_after = epoch + now + lifetime;
}

fn ca_params() -> CertificateParams {
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, CA_COMMON_NAME);
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    validity(&mut params, CA_LIFETIME);
    params
}

fn leaf_params(identity: PeerIdentity) -> Result<CertificateParams, String> {
    let name = identity.dns_name();
    let mut params = CertificateParams::default();
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, name.as_str());
    params.subject_alt_names = vec![SanType::DnsName(
        name.as_str()
            .try_into()
            .map_err(|err| format!("{name}: {err}"))?,
    )];
    params.is_ca = IsCa::ExplicitNoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = match identity {
        PeerIdentity::Node(_) => vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ],
        PeerIdentity::Gateway => vec![ExtendedKeyUsagePurpose::ClientAuth],
    };
    validity(&mut params, LEAF_LIFETIME);
    Ok(params)
}

fn create_private_dir(path: &Path, recursive: bool) -> Result<(), String> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(path)
        .map_err(|err| format!("create {}: {err}", path.display()))
}

fn write_new(path: &Path, contents: &[u8], mode: u32) -> Result<(), String> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, mode);
    #[cfg(not(unix))]
    let _ = mode;
    let mut file = options
        .open(path)
        .map_err(|err| format!("create {}: {err}", path.display()))?;
    file.write_all(contents)
        .and_then(|()| file.sync_all())
        .map_err(|err| format!("write {}: {err}", path.display()))
}

#[cfg(test)]
struct TestPki {
    ca: CertificateDer<'static>,
    leaves: Vec<(PeerIdentity, CertificateDer<'static>, Vec<u8>)>,
}

/// In-memory CA and certificates for every identity of one test cluster, shared by all tests.
#[cfg(test)]
fn test_pki() -> &'static TestPki {
    use std::sync::OnceLock;
    static PKI: OnceLock<TestPki> = OnceLock::new();
    PKI.get_or_init(|| {
        let ca_key = new_key().unwrap();
        let ca = ca_params().self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params(), ca_key);
        let leaves = identities(&VOTERS)
            .map(|identity| {
                let (cert, key) = issue(identity, &issuer).unwrap();
                (identity, cert.der().clone(), key.serialize_der())
            })
            .collect();
        TestPki {
            ca: ca.der().clone(),
            leaves,
        }
    })
}

#[cfg(test)]
pub(crate) fn test_ca() -> CertificateDer<'static> {
    test_pki().ca.clone()
}

#[cfg(test)]
pub(crate) fn test_tls(identity: PeerIdentity) -> Arc<PeerTls> {
    let pki = test_pki();
    let (_, cert, key) = pki.leaves.iter().find(|(id, ..)| *id == identity).unwrap();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.clone()));
    Arc::new(PeerTls::new(pki.ca.clone(), vec![cert.clone()], key, identity, &VOTERS).unwrap())
}

#[cfg(test)]
mod tests {
    use super::VOTERS as STORAGE_NODES;
    use super::*;

    #[test]
    fn certificates_cover_only_the_requested_storage_set() {
        let temp = tempfile::tempdir().unwrap();
        let out = temp.path().join("tls");
        assert!(create_peer_certificates_for_nodes(&out, 2).is_err());
        assert!(create_peer_certificates_for_nodes(&out, 7).is_err());
        assert!(!out.exists());
        let single = temp.path().join("single");
        assert_eq!(
            create_peer_certificates_for_nodes(&single, 1)
                .unwrap()
                .len(),
            2
        );
        PeerTls::load(&single.join("node-1"), PeerIdentity::Node(1), &[1]).unwrap();
        assert!(!single.join("node-2").exists());
        create_peer_certificates_for_nodes(&out, 4).unwrap();
        let fourth = out.join("node-4");
        assert!(!out.join("node-5").exists());
        PeerTls::load(&fourth, PeerIdentity::Node(4), &[1, 2, 3, 4]).unwrap();
        assert!(PeerTls::load(&fourth, PeerIdentity::Node(4), &VOTERS).is_err());
        assert_eq!(
            create_peer_certificates_for_nodes(&out, 6).unwrap().len(),
            2
        );
        assert!(create_peer_certificates_for_nodes(&out, 6)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn issued_identities_load_only_as_themselves_and_reissue_from_the_same_ca() {
        let temp = tempfile::tempdir().unwrap();
        let out = temp.path().join("tls");
        assert_eq!(create_peer_certificates(&out).unwrap().len(), 4);
        let node = |id: u64| out.join(format!("node-{id}"));
        let first = PeerTls::load(&node(1), PeerIdentity::Node(1), &STORAGE_NODES).unwrap();
        assert!(PeerTls::load(&node(1), PeerIdentity::Node(2), &STORAGE_NODES).is_err());
        assert!(PeerTls::load(&node(1), PeerIdentity::Gateway, &STORAGE_NODES).is_err());
        let gateway = out.join("gateway");
        PeerTls::load(&gateway, PeerIdentity::Gateway, &STORAGE_NODES).unwrap();
        let err = PeerTls::load(&gateway, PeerIdentity::Node(1), &STORAGE_NODES)
            .err()
            .unwrap();
        assert!(err.contains("must name exactly node-1.hourwing"), "{err}");
        let err = PeerTls::load(&node(2), PeerIdentity::Node(1), &STORAGE_NODES)
            .err()
            .unwrap();
        assert!(err.contains("must name exactly node-1.hourwing"), "{err}");

        // Nothing is overwritten; a removed identity is reissued by the same CA.
        let old_cert = std::fs::read(node(2).join(CERT_FILE)).unwrap();
        assert!(create_peer_certificates(&out).unwrap().is_empty());
        assert_eq!(std::fs::read(node(2).join(CERT_FILE)).unwrap(), old_cert);
        std::fs::remove_dir_all(node(2)).unwrap();
        assert_eq!(create_peer_certificates(&out).unwrap(), [node(2)]);
        assert_ne!(std::fs::read(node(2).join(CERT_FILE)).unwrap(), old_cert);
        let reissued = PeerTls::load(&node(2), PeerIdentity::Node(2), &STORAGE_NODES).unwrap();
        drop((first, reissued));
        let ca = std::fs::read(out.join(CA_FILE)).unwrap();
        assert_eq!(std::fs::read(node(2).join(CA_FILE)).unwrap(), ca);

        // A certificate from another cluster CA is not accepted against this CA.
        let other = temp.path().join("other");
        create_peer_certificates(&other).unwrap();
        std::fs::copy(out.join(CA_FILE), other.join("node-1").join(CA_FILE)).unwrap();
        let err = PeerTls::load(&other.join("node-1"), PeerIdentity::Node(1), &STORAGE_NODES)
            .err()
            .unwrap();
        assert!(err.contains("not a client certificate"), "{err}");
    }
}
