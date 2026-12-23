// SPDX-License-Identifier: Apache-2.0
//! Mutual TLS identities for peer RPC.
//!
//! One private CA per cluster signs a certificate for each storage node (`node-<id>.hourwing`,
//! usable as server and client) and one certificate shared by gateways (`gateway.hourwing`,
//! client only). Peers prove who they are with these certificates, so request frames carry no
//! secret and no claimed sender.
//!
//! The CA revokes a certificate by listing it in a CRL, `crl.pem`. Each process rereads the
//! `crl.pem` of its identity directory every two seconds: later handshakes check it, and
//! connections with a peer whose certificate it revokes close.

use crate::product::{MAX_STORAGE_NODES, VOTERS};
use parking_lot::{Mutex, RwLock};
use rcgen::{
    date_time_ymd, BasicConstraints, CertificateParams, CertificateRevocationListParams,
    DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyPair,
    KeyUsagePurpose, RevokedCertParams, SanType, SerialNumber, PKCS_ECDSA_P256_SHA256,
};
use rustls::client::danger::ServerCertVerifier;
use rustls::client::{verify_server_name, Resumption, WebPkiServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
    UnixTime,
};
use rustls::server::danger::ClientCertVerifier;
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::{CertificateError, ClientConfig, RootCertStore, ServerConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

pub(crate) const CA_FILE: &str = "ca.pem";
pub(crate) const CERT_FILE: &str = "cert.pem";
pub(crate) const KEY_FILE: &str = "key.pem";
/// The CA's revocation list, in the CA directory and in every identity directory.
pub(crate) const CRL_FILE: &str = "crl.pem";
const CA_KEY_FILE: &str = "ca.key";
/// Where `hourwing cert --revoke` moves a revoked identity directory.
const REVOKED_DIR: &str = "revoked";
const CA_COMMON_NAME: &str = "Hourwing cluster CA";
const CA_LIFETIME: Duration = Duration::from_secs(10 * 365 * 86_400);
const LEAF_LIFETIME: Duration = Duration::from_secs(5 * 365 * 86_400);
const CLOCK_SKEW: Duration = Duration::from_secs(3_600);
/// How often a process rereads its `crl.pem`.
const CRL_POLL: Duration = Duration::from_secs(2);

// A process runs one peer TLS identity, so its revocation metrics are process-wide.
static CRL_REVOKED: AtomicU64 = AtomicU64::new(0);
static CRL_REFUSED: AtomicU64 = AtomicU64::new(0);
static SELF_REVOKED: AtomicU64 = AtomicU64::new(0);
static REVOKED_HANDSHAKES: AtomicU64 = AtomicU64::new(0);
static REVOKED_CONNECTIONS: AtomicU64 = AtomicU64::new(0);
static HANDSHAKE_LOGGED: Mutex<Option<Instant>> = Mutex::new(None);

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

/// Whether `name` is the directory name of an identity: `gateway` or `node-<id>`.
fn is_identity_name(name: &str) -> bool {
    name == PeerIdentity::Gateway.dir_name()
        || name
            .strip_prefix("node-")
            .and_then(|id| id.parse().ok())
            .is_some_and(|id| PeerIdentity::Node(id).dir_name() == name)
}

/// TLS 1.3 client and server configuration for one process, both pinned to the cluster CA and
/// to the CRL in force.
pub(crate) struct PeerTls {
    identity: PeerIdentity,
    ca_sha256: String,
    leaf_spki_sha256: String,
    material: Material,
    crl_path: Option<PathBuf>,
    state: RwLock<State>,
    changes: watch::Sender<u64>,
}

/// The certificate chain and key a process proves itself with, and the CA it trusts.
struct Material {
    provider: Arc<CryptoProvider>,
    roots: Arc<RootCertStore>,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

struct State {
    configs: Configs,
    /// The `crl.pem` in force and the serial numbers it revokes.
    crl: Option<(Vec<u8>, BTreeSet<Vec<u8>>)>,
    /// The last `crl.pem` refused, so that each bad file is reported once.
    refused: Option<Vec<u8>>,
    unreadable: bool,
}

struct Configs {
    client: Arc<ClientConfig>,
    acceptor: tokio_rustls::TlsAcceptor,
    verifier: Arc<dyn ClientCertVerifier>,
}

impl PeerTls {
    /// Loads `ca.pem`, `cert.pem`, `key.pem` and, when present, `crl.pem` from `dir`, then
    /// rereads `crl.pem` every two seconds. Fails unless the certificate chains to the CA, names
    /// exactly `identity` among the gateway and `nodes`, and is not revoked by the CRL.
    pub(crate) fn load(
        dir: &Path,
        identity: PeerIdentity,
        nodes: &[u64],
    ) -> Result<Arc<Self>, String> {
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
        let in_dir = |err: String| format!("peer TLS in {}: {err}", dir.display());
        let mut tls = Self::new(ca, chain, key, identity, nodes).map_err(in_dir)?;
        let crl_path = path(CRL_FILE);
        match std::fs::read(&crl_path) {
            Ok(file) => {
                let (configs, revoked, own) = tls
                    .material
                    .revocations(&file)
                    .map_err(|err| in_dir(format!("{CRL_FILE}: {err}")))?;
                if own {
                    return Err(in_dir(format!(
                        "{CRL_FILE} revokes the certificate of {}; issue a new identity with `hourwing cert`",
                        identity.dns_name()
                    )));
                }
                tracing::info!(
                    path = %crl_path.display(),
                    revoked = revoked.len(),
                    "loaded the peer certificate revocation list"
                );
                CRL_REVOKED.store(revoked.len() as u64, Ordering::Relaxed);
                let state = tls.state.get_mut();
                state.configs = configs;
                state.crl = Some((file, revoked));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(format!("read {}: {err}", crl_path.display())),
        }
        tls.crl_path = Some(crl_path);
        let tls = Arc::new(tls);
        watch_crl(Arc::downgrade(&tls));
        Ok(tls)
    }

    fn new(
        ca: CertificateDer<'static>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        identity: PeerIdentity,
        nodes: &[u64],
    ) -> Result<Self, String> {
        let ca_sha256 = sha256_hex(ca.as_ref());
        let mut roots = RootCertStore::empty();
        roots
            .add(ca)
            .map_err(|err| format!("CA certificate: {err}"))?;
        let material = Material {
            provider: crypto_provider(),
            roots: Arc::new(roots),
            chain,
            key,
        };
        let (configs, _) = material.configs(&[])?;
        let (leaf, intermediates) = material
            .chain
            .split_first()
            .ok_or("certificate file holds no certificate")?;
        let leaf_spki_sha256 = sha256_hex(extract_cert_spki_der(leaf.as_ref())?);
        if identify(leaf, nodes) != Some(identity) {
            return Err(format!(
                "certificate must name exactly {} among the cluster identities",
                identity.dns_name()
            ));
        }
        if let PeerIdentity::Node(_) = identity {
            WebPkiServerVerifier::builder_with_provider(
                Arc::clone(&material.roots),
                Arc::clone(&material.provider),
            )
            .build()
            .map_err(|err| err.to_string())?
            .verify_server_cert(
                leaf,
                intermediates,
                &identity.server_name().map_err(|err| err.to_string())?,
                &[],
                UnixTime::now(),
            )
            .map_err(|err| format!("certificate is not a server certificate: {err}"))?;
        }
        Ok(Self {
            identity,
            ca_sha256,
            leaf_spki_sha256,
            material,
            crl_path: None,
            state: RwLock::new(State {
                configs,
                crl: None,
                refused: None,
                unreadable: false,
            }),
            changes: watch::channel(0).0,
        })
    }

    pub(crate) fn ca_sha256(&self) -> &str {
        &self.ca_sha256
    }

    pub(crate) fn leaf_spki_sha256(&self) -> &str {
        &self.leaf_spki_sha256
    }

    /// The client configuration for a new connection.
    pub(crate) fn client(&self) -> Arc<ClientConfig> {
        Arc::clone(&self.state.read().configs.client)
    }

    /// The acceptor for a new connection.
    pub(crate) fn acceptor(&self) -> tokio_rustls::TlsAcceptor {
        self.state.read().configs.acceptor.clone()
    }

    /// Watches whether the CRL in force revokes `peer`, the certificate the other side of an
    /// established connection presented.
    pub(crate) fn watch(self: &Arc<Self>, peer: CertificateDer<'static>) -> RevocationWatch {
        let changes = self.changes.subscribe();
        // A list applied after the handshake verified the peer and before the subscription.
        let revoked = self.revokes(&peer);
        RevocationWatch {
            tls: Arc::clone(self),
            peer,
            changes,
            revoked,
        }
    }

    fn revokes(&self, cert: &CertificateDer<'_>) -> bool {
        let verifier = {
            let state = self.state.read();
            if state.crl.is_none() {
                return false;
            }
            Arc::clone(&state.configs.verifier)
        };
        matches!(
            verifier.verify_client_cert(cert, &[], UnixTime::now()),
            Err(rustls::Error::InvalidCertificate(CertificateError::Revoked))
        )
    }

    /// Applies a changed `crl.pem`. A file that does not verify against the CA, or that no longer
    /// revokes a certificate the list in force revokes, is refused once and the list in force
    /// stays, as it does when the file disappears.
    pub(crate) fn reload(&self) {
        let Some(path) = &self.crl_path else {
            return;
        };
        let file = match std::fs::read(path) {
            Ok(file) => file,
            Err(err) => {
                let mut state = self.state.write();
                if state.crl.is_some() && !std::mem::replace(&mut state.unreadable, true) {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "cannot read the peer certificate revocation list; the list in force stays"
                    );
                }
                return;
            }
        };
        let current = {
            let state = self.state.read();
            let applied = state
                .crl
                .as_ref()
                .is_some_and(|(applied, _)| *applied == file);
            if applied || state.refused.as_ref() == Some(&file) {
                return;
            }
            state.crl.as_ref().map(|(_, revoked)| revoked.clone())
        };
        let checked = self
            .material
            .revocations(&file)
            .and_then(|(configs, revoked, own)| {
                let withdrawn = current
                    .as_ref()
                    .map_or(0, |current| current.difference(&revoked).count());
                if withdrawn > 0 {
                    return Err(format!(
                        "it no longer revokes {withdrawn} certificate(s) in force; restart the process to withdraw a revocation"
                    ));
                }
                Ok((configs, revoked, own))
            });
        let mut state = self.state.write();
        match checked {
            Ok((configs, revoked, own)) => {
                let count = revoked.len();
                *state = State {
                    configs,
                    crl: Some((file, revoked)),
                    refused: None,
                    unreadable: false,
                };
                drop(state);
                CRL_REVOKED.store(count as u64, Ordering::Relaxed);
                SELF_REVOKED.store(u64::from(own), Ordering::Relaxed);
                self.changes.send_modify(|generation| *generation += 1);
                tracing::info!(
                    path = %path.display(),
                    revoked = count,
                    "applied the peer certificate revocation list"
                );
                if own {
                    tracing::error!(
                        identity = %self.identity.dns_name(),
                        "the peer certificate revocation list revokes this process's certificate: peers refuse it until it restarts with a new identity from `hourwing cert`"
                    );
                }
            }
            Err(err) => {
                state.refused = Some(file);
                drop(state);
                CRL_REFUSED.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    path = %path.display(),
                    error = %err,
                    "refused the peer certificate revocation list; the list in force stays"
                );
            }
        }
    }

    #[cfg(test)]
    fn revoked(&self) -> Option<usize> {
        self.state
            .read()
            .crl
            .as_ref()
            .map(|(_, revoked)| revoked.len())
    }
}

impl Material {
    /// Configurations that trust the CA and honour `crls`, and whether `crls` revoke this
    /// process's own certificate. Fails unless that certificate otherwise verifies: all Hourwing
    /// CAs share one name, so a CRL of another cluster's CA fails here instead of making every
    /// peer untrusted.
    fn configs(
        &self,
        crls: &[CertificateRevocationListDer<'static>],
    ) -> Result<(Configs, bool), String> {
        let (leaf, intermediates) = self
            .chain
            .split_first()
            .ok_or("certificate file holds no certificate")?;
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::clone(&self.roots),
            Arc::clone(&self.provider),
        )
        .with_crls(crls.iter().cloned())
        .build()
        .map_err(|err| err.to_string())?;
        let own_revoked = match verifier.verify_client_cert(leaf, intermediates, UnixTime::now()) {
            Ok(_) => false,
            Err(rustls::Error::InvalidCertificate(CertificateError::Revoked)) => true,
            Err(err) if crls.is_empty() => {
                return Err(format!(
                    "certificate is not a client certificate of this CA: {err}"
                ))
            }
            Err(err) => return Err(format!("does not verify against this identity's CA: {err}")),
        };
        let server_verifier = WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&self.roots),
            Arc::clone(&self.provider),
        )
        .with_crls(crls.iter().cloned())
        .build()
        .map_err(|err| err.to_string())?;
        let tls13 = [&rustls::version::TLS13];
        let mut client = ClientConfig::builder_with_provider(Arc::clone(&self.provider))
            .with_protocol_versions(&tls13)
            .map_err(|err| err.to_string())?
            .with_webpki_verifier(server_verifier)
            .with_client_auth_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|err| format!("private key: {err}"))?;
        client.resumption = Resumption::disabled();
        let mut server = ServerConfig::builder_with_provider(Arc::clone(&self.provider))
            .with_protocol_versions(&tls13)
            .map_err(|err| err.to_string())?
            .with_client_cert_verifier(Arc::clone(&verifier))
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|err| format!("private key: {err}"))?;
        // Peer connections are long-lived and never resume, so tickets would only add bytes.
        server.send_tls13_tickets = 0;
        let configs = Configs {
            client: Arc::new(client),
            acceptor: Arc::new(server).into(),
            verifier,
        };
        Ok((configs, own_revoked))
    }

    /// The configurations for the CRLs in a `crl.pem` file, the serial numbers they revoke and
    /// whether they revoke this process's certificate.
    fn revocations(&self, file: &[u8]) -> Result<(Configs, BTreeSet<Vec<u8>>, bool), String> {
        let crls = parse_crls(file)?;
        let revoked = revoked_entries(&crls)?
            .into_iter()
            .map(|(serial, _)| serial)
            .collect();
        let (configs, own) = self.configs(&crls)?;
        Ok((configs, revoked, own))
    }
}

/// Ends once the CRL in force revokes the certificate the other side of one connection
/// presented.
pub(crate) struct RevocationWatch {
    tls: Arc<PeerTls>,
    peer: CertificateDer<'static>,
    changes: watch::Receiver<u64>,
    revoked: bool,
}

impl RevocationWatch {
    /// Resolves once the peer's certificate is revoked, and never otherwise. Cancel safe.
    pub(crate) async fn revoked(&mut self) {
        while !self.revoked {
            if self.changes.changed().await.is_err() {
                return std::future::pending().await;
            }
            self.revoked = self.tls.revokes(&self.peer);
        }
        REVOKED_CONNECTIONS.fetch_add(1, Ordering::Relaxed);
    }
}

/// Rereads `crl.pem` every [`CRL_POLL`] until the identity is dropped.
fn watch_crl(tls: Weak<PeerTls>) {
    let watcher = std::thread::Builder::new()
        .name("hourwing-peer-crl".into())
        .spawn(move || loop {
            std::thread::sleep(CRL_POLL);
            let Some(tls) = tls.upgrade() else {
                return;
            };
            tls.reload();
        });
    if let Err(err) = watcher {
        tracing::error!(
            error = %err,
            "cannot reread the peer certificate revocation list; a changed crl.pem applies after a restart"
        );
    }
}

fn parse_crls(file: &[u8]) -> Result<Vec<CertificateRevocationListDer<'static>>, String> {
    let crls = CertificateRevocationListDer::pem_slice_iter(file)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("read: {err}"))?;
    if crls.is_empty() {
        return Err("holds no CRL".into());
    }
    Ok(crls)
}

/// The serial number and revocation time of every certificate `crls` revoke.
fn revoked_entries(
    crls: &[CertificateRevocationListDer<'_>],
) -> Result<Vec<(Vec<u8>, UnixTime)>, String> {
    let mut entries = Vec::new();
    for crl in crls {
        let parsed = webpki::BorrowedCertRevocationList::from_der(crl)
            .map_err(|err| format!("parse: {err}"))?;
        for entry in &parsed {
            let entry = entry.map_err(|err| format!("parse: {err}"))?;
            entries.push((entry.serial_number.to_vec(), entry.revocation_date));
        }
    }
    Ok(entries)
}

/// Counts a handshake that failed because the peer's certificate is revoked, and logs one such
/// refusal a minute.
pub(crate) fn note_handshake_error(error: &io::Error) {
    let revoked = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        .is_some_and(|inner| {
            matches!(
                inner,
                rustls::Error::InvalidCertificate(CertificateError::Revoked)
            )
        });
    if !revoked {
        return;
    }
    REVOKED_HANDSHAKES.fetch_add(1, Ordering::Relaxed);
    let mut logged = HANDSHAKE_LOGGED.lock();
    if logged.is_none_or(|at| at.elapsed() >= Duration::from_secs(60)) {
        *logged = Some(Instant::now());
        tracing::warn!("refused a peer connection: the CRL revokes the peer's certificate");
    }
}

/// Appends this process's peer certificate revocation metrics.
pub(crate) fn append_metrics(out: &mut String) {
    for (name, kind, value) in [
        ("hourwing_peer_crl_revoked", "gauge", &CRL_REVOKED),
        ("hourwing_peer_crl_refused_total", "counter", &CRL_REFUSED),
        ("hourwing_peer_certificate_revoked", "gauge", &SELF_REVOKED),
    ] {
        let value = value.load(Ordering::Relaxed);
        let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {value}");
    }
    let _ = writeln!(out, "# TYPE hourwing_peer_revoked_total counter");
    for (event, counter) in [
        ("handshake", &REVOKED_HANDSHAKES),
        ("connection", &REVOKED_CONNECTIONS),
    ] {
        let value = counter.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "hourwing_peer_revoked_total{{event=\"{event}\"}} {value}"
        );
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

/// Computes lowercase hex SHA-256 of arbitrary bytes.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

type DerTlv<'a> = (u8, &'a [u8], &'a [u8], &'a [u8]);

fn read_der_tlv(input: &[u8]) -> Result<DerTlv<'_>, String> {
    let (&tag, rest) = input
        .split_first()
        .ok_or_else(|| "truncated DER TLV tag".to_owned())?;
    let (&first_len, mut rest) = rest
        .split_first()
        .ok_or_else(|| "truncated DER TLV length".to_owned())?;
    let len_bytes: usize;
    let value_len: usize;
    if first_len & 0x80 == 0 {
        len_bytes = 1;
        value_len = first_len as usize;
    } else {
        let count = (first_len & 0x7f) as usize;
        if count == 0 || count > std::mem::size_of::<usize>() || rest.len() < count {
            return Err("invalid DER long-form length".into());
        }
        let mut n = 0usize;
        for &b in &rest[..count] {
            n = (n << 8) | (b as usize);
        }
        len_bytes = 1 + count;
        value_len = n;
        rest = &rest[count..];
    }
    if rest.len() < value_len {
        return Err("truncated DER TLV value".into());
    }
    let total_len = 1 + len_bytes + value_len;
    Ok((
        tag,
        &input[..total_len],
        &rest[..value_len],
        &rest[value_len..],
    ))
}

/// Extracts the exact DER-encoded `SubjectPublicKeyInfo` TLV bytes from an X.509 certificate DER.
pub fn extract_cert_spki_der(cert_der: &[u8]) -> Result<&[u8], String> {
    let (cert_tag, _, cert_val, trailing) = read_der_tlv(cert_der)?;
    if cert_tag != 0x30 || !trailing.is_empty() {
        return Err("X.509 certificate is not a single DER SEQUENCE".into());
    }
    let (tbs_tag, _, mut tbs, _) = read_der_tlv(cert_val)?;
    if tbs_tag != 0x30 {
        return Err("X.509 TBSCertificate is not a DER SEQUENCE".into());
    }
    // Optional [0] EXPLICIT version
    if tbs.first().copied() == Some(0xA0) {
        let (_, _, _, next) = read_der_tlv(tbs)?;
        tbs = next;
    }
    // Skip serialNumber, signature, issuer, validity, subject (5 TLVs)
    for _ in 0..5 {
        let (_, _, _, next) = read_der_tlv(tbs)?;
        tbs = next;
    }
    let (spki_tag, spki_tlv, _, _) = read_der_tlv(tbs)?;
    if spki_tag != 0x30 {
        return Err("X.509 SubjectPublicKeyInfo is not a DER SEQUENCE".into());
    }
    Ok(spki_tlv)
}

/// Public SHA-256 fingerprints of one peer TLS identity (`ca.pem` DER and leaf `cert.pem` SPKI).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerTlsFingerprints {
    pub ca_sha256: String,
    pub leaf_spki_sha256: String,
}

/// Public SHA-256 fingerprints of an isolated restored cluster's new peer TLS directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerTlsClusterFingerprints {
    pub ca_sha256: String,
    pub leaf_spki_sha256_by_node: BTreeMap<u64, String>,
}

/// Reads ONLY public `ca.pem` and `cert.pem` inside `identity_dir` and returns their SHA-256
/// fingerprints (never reads `key.pem` or `ca.key`).
pub fn inspect_peer_tls_fingerprints(identity_dir: &Path) -> Result<PeerTlsFingerprints, String> {
    let ca_path = identity_dir.join(CA_FILE);
    let cert_path = identity_dir.join(CERT_FILE);
    let ca = CertificateDer::from_pem_file(&ca_path)
        .map_err(|e| format!("read {}: {e}", ca_path.display()))?;
    let chain = CertificateDer::pem_file_iter(&cert_path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| format!("read {}: {e}", cert_path.display()))?;
    let leaf = chain
        .first()
        .ok_or_else(|| format!("{} contains no certificate", cert_path.display()))?;
    let spki = extract_cert_spki_der(leaf.as_ref())?;
    Ok(PeerTlsFingerprints {
        ca_sha256: sha256_hex(ca.as_ref()),
        leaf_spki_sha256: sha256_hex(spki),
    })
}

/// Verifies that `key.pem` inside `identity_dir` parses cleanly and its derived public key
/// `SubjectPublicKeyInfo` DER matches the leaf `cert.pem` SPKI byte-for-byte, returning the
/// lowercase hex SHA-256 of the matched SPKI.
fn verify_key_matches_cert_spki(identity_dir: &Path, label: &str) -> Result<String, String> {
    let cert_path = identity_dir.join(CERT_FILE);
    let key_path = identity_dir.join(KEY_FILE);
    let chain = CertificateDer::pem_file_iter(&cert_path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| format!("read {}: {e}", cert_path.display()))?;
    let leaf = chain
        .first()
        .ok_or_else(|| format!("{} contains no certificate", cert_path.display()))?;
    let cert_spki = extract_cert_spki_der(leaf.as_ref())?;
    let key = PrivateKeyDer::from_pem_file(&key_path)
        .map_err(|e| format!("read {}: {e}", key_path.display()))?;
    let signing_key = crypto_provider()
        .key_provider
        .load_private_key(key)
        .map_err(|e| format!("parse {}: {e}", key_path.display()))?;
    let key_spki = signing_key.public_key().ok_or_else(|| {
        format!(
            "cannot extract public key SPKI from {} for {label}",
            key_path.display()
        )
    })?;
    if key_spki.as_ref() != cert_spki {
        return Err(format!(
            "refusing restore TLS in {}: {KEY_FILE} public key does not match {CERT_FILE} for {label}",
            identity_dir.display()
        ));
    }
    Ok(sha256_hex(key_spki.as_ref()))
}

/// Validates a fresh peer TLS directory for an isolated B2 restore (§4.3):
/// - Every `node-<id>` in `target_nodes` (and `gateway`, if present) must have regular
///   non-symlink files only, exact byte-for-byte `key.pem`/`cert.pem` SPKI match, and load
///   cleanly via `PeerTls::load` (verifying full CA signature chain, exact SAN identity,
///   and non-revocation).
/// - All identities must share one single new CA (rejects mixed CAs).
/// - The new CA DER SHA-256 must differ from `source_ca_sha256` (rejects source CA reuse).
/// - Every leaf SPKI SHA-256 must differ from every source leaf SPKI and be unique across
///   restored identities (rejects leaf key reuse).
/// - No identity directory may contain `ca.key`, symlinks, or unexpected files.
pub fn verify_isolated_restore_tls_dir(
    new_tls_dir: &Path,
    target_nodes: &[u64],
    source_ca_sha256: &str,
    source_leaf_spki_by_node: &BTreeMap<u64, String>,
) -> Result<PeerTlsClusterFingerprints, String> {
    if target_nodes.is_empty() {
        return Err("target_nodes must be non-empty".into());
    }
    let dir_meta = std::fs::symlink_metadata(new_tls_dir)
        .map_err(|e| format!("stat {}: {e}", new_tls_dir.display()))?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(format!(
            "new TLS directory {} must be a real non-symlink directory",
            new_tls_dir.display()
        ));
    }
    let source_spkis: BTreeSet<&str> = source_leaf_spki_by_node
        .values()
        .map(String::as_str)
        .collect();

    let mut shared_new_ca: Option<String> = None;
    let mut seen_new_spkis: BTreeSet<String> = BTreeSet::new();
    let mut new_spki_by_node = BTreeMap::new();

    let mut validate_identity_dir = |ident_dir: &Path,
                                     identity: PeerIdentity,
                                     label: &str|
     -> Result<String, String> {
        let meta = std::fs::symlink_metadata(ident_dir)
            .map_err(|e| format!("stat {}: {e}", ident_dir.display()))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "{label} TLS directory {} must be a real non-symlink directory",
                ident_dir.display()
            ));
        }
        for entry in std::fs::read_dir(ident_dir)
            .map_err(|e| format!("read_dir {}: {e}", ident_dir.display()))?
        {
            let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
            let ftype = entry
                .file_type()
                .map_err(|e| format!("file_type {}: {e}", entry.path().display()))?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| format!("non-UTF-8 file name in {label} TLS directory"))?;
            if name == CA_KEY_FILE {
                return Err(format!(
                    "refusing {label} TLS directory {}: must not contain {CA_KEY_FILE}",
                    ident_dir.display()
                ));
            }
            if !matches!(name.as_str(), CA_FILE | CERT_FILE | KEY_FILE | CRL_FILE) {
                return Err(format!(
                    "unexpected file '{name}' in {label} TLS directory {}",
                    ident_dir.display()
                ));
            }
            if ftype.is_symlink() || !ftype.is_file() {
                return Err(format!(
                    "refusing non-regular or symlink TLS file '{name}' in {}",
                    ident_dir.display()
                ));
            }
        }
        let matched_spki = verify_key_matches_cert_spki(ident_dir, label)?;
        let loaded = PeerTls::load(ident_dir, identity, target_nodes)?;
        let node_ca = loaded.ca_sha256().to_owned();
        let node_spki = loaded.leaf_spki_sha256().to_owned();
        if node_spki != matched_spki {
            return Err(format!(
                "refusing restore TLS in {}: {label} SPKI mismatch between {KEY_FILE} and {CERT_FILE}",
                new_tls_dir.display()
            ));
        }
        if node_ca == source_ca_sha256 {
            return Err(format!(
                "refusing restore TLS in {}: {label} reuses source cluster CA fingerprint ({source_ca_sha256})",
                new_tls_dir.display()
            ));
        }
        if source_spkis.contains(node_spki.as_str()) {
            return Err(format!(
                "refusing restore TLS in {}: {label} reuses a source cluster leaf public key",
                new_tls_dir.display()
            ));
        }
        if !seen_new_spkis.insert(node_spki.clone()) {
            return Err(format!(
                "refusing restore TLS in {}: duplicate leaf public key detected on {label}",
                new_tls_dir.display()
            ));
        }
        if let Some(prev_ca) = &shared_new_ca {
            if prev_ca != &node_ca {
                return Err(format!(
                    "mixed CAs detected in {}: {label} CA differs from sibling identities",
                    new_tls_dir.display()
                ));
            }
        } else {
            shared_new_ca = Some(node_ca);
        }
        Ok(node_spki)
    };

    for &nid in target_nodes {
        let label = PeerIdentity::Node(nid).dir_name();
        let node_dir = new_tls_dir.join(&label);
        let node_spki = validate_identity_dir(&node_dir, PeerIdentity::Node(nid), &label)?;
        new_spki_by_node.insert(nid, node_spki);
    }

    let gateway_dir = new_tls_dir.join(PeerIdentity::Gateway.dir_name());
    if std::fs::symlink_metadata(&gateway_dir).is_ok() {
        let _ = validate_identity_dir(&gateway_dir, PeerIdentity::Gateway, "gateway")?;
    }

    let ca_sha256 = shared_new_ca.ok_or_else(|| "no node identities validated".to_owned())?;
    Ok(PeerTlsClusterFingerprints {
        ca_sha256,
        leaf_spki_sha256_by_node: new_spki_by_node,
    })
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

/// Creates peer TLS material under `out`: `ca.pem`, `ca.key` and an empty revocation list
/// `crl.pem`, then one directory per identity (`node-1` to `node-3` and `gateway`) holding
/// `ca.pem`, `cert.pem`, `key.pem` and `crl.pem`.
///
/// Existing files are never overwritten. A missing identity directory is issued from the existing
/// CA, which is how a node certificate is rotated. Returns the directories it created.
pub fn create_peer_certificates(out: &Path) -> Result<Vec<PathBuf>, String> {
    create_peer_certificates_for_nodes(out, VOTERS.len())
}

/// Issue identities for a fresh, fixed-size storage cluster using the same CA on repeat calls:
/// one node in single-node mode, or three to six. A new identity directory also gets the CA's
/// `crl.pem`, when it has one.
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
            let crl = sign_crl(&key, &[])?;
            write_new(&ca_key_path, key.serialize_pem().as_bytes(), 0o600)?;
            write_new(&ca_path, ca.pem().as_bytes(), 0o644)?;
            write_new(&out.join(CRL_FILE), crl.as_bytes(), 0o644)?;
            (ca.pem(), key)
        }
        Err(err) => return Err(format!("read {}: {err}", ca_key_path.display())),
    };
    let crl_path = out.join(CRL_FILE);
    let crl = match std::fs::read(&crl_path) {
        Ok(crl) => Some(crl),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => return Err(format!("read {}: {err}", crl_path.display())),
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
        if let Some(crl) = &crl {
            write_new(&staging.join(CRL_FILE), crl, 0o644)?;
        }
        std::fs::rename(&staging, &dir)
            .map_err(|err| format!("publish {}: {err}", dir.display()))?;
        created.push(dir);
    }
    Ok(created)
}

/// What [`revoke_peer_certificate`] did.
#[derive(Debug)]
pub struct RevokedCertificate {
    /// The name the certificate carries, such as `node-2.hourwing`.
    pub name: String,
    /// The certificate's serial number in hex.
    pub serial: String,
    /// False when the CRL already revoked the certificate.
    pub newly: bool,
    /// How many certificates the CRL revokes.
    pub revoked: usize,
    /// Where the identity directory moved, when `target` named one.
    pub moved: Option<PathBuf>,
    /// The identity directories whose `crl.pem` changed.
    pub updated: Vec<PathBuf>,
}

/// Revokes a certificate of the CA in `out`. `target` names an identity directory there
/// (`node-<id>` or `gateway`) or a certificate file.
///
/// Adds the certificate to `out/crl.pem`, signed with `out/ca.key`, copies that file into every
/// identity directory of `out` and moves a named identity directory to `out/revoked/`, so that
/// [`create_peer_certificates_for_nodes`] issues a replacement. Revocations accumulate, and
/// revoking a certificate again changes nothing.
pub fn revoke_peer_certificate(out: &Path, target: &str) -> Result<RevokedCertificate, String> {
    let ca_key_path = out.join(CA_KEY_FILE);
    let key_pem = std::fs::read_to_string(&ca_key_path).map_err(|err| {
        format!(
            "read {}: {err}; revoke on the host that keeps the CA key",
            ca_key_path.display()
        )
    })?;
    let ca_key = KeyPair::from_pem(&key_pem).map_err(|err| format!("parse CA key: {err}"))?;
    let ca_path = out.join(CA_FILE);
    let ca = CertificateDer::from_pem_file(&ca_path)
        .map_err(|err| format!("read {}: {err}", ca_path.display()))?;
    let named = is_identity_name(target).then(|| out.join(target));
    let cert_path = match &named {
        Some(dir) if !dir.is_dir() => {
            return Err(format!(
                "{} is not an identity directory; pass the certificate file to revoke",
                dir.display()
            ))
        }
        Some(dir) => dir.join(CERT_FILE),
        None => PathBuf::from(target),
    };
    let cert = CertificateDer::from_pem_file(&cert_path)
        .map_err(|err| format!("read {}: {err}", cert_path.display()))?;
    let mut roots = RootCertStore::empty();
    roots
        .add(ca)
        .map_err(|err| format!("CA certificate: {err}"))?;
    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), crypto_provider())
        .build()
        .map_err(|err| err.to_string())?
        .verify_client_cert(&cert, &[], UnixTime::now())
        .map_err(|err| {
            format!(
                "{} is not a certificate of this CA: {err}",
                cert_path.display()
            )
        })?;
    let parsed = webpki::EndEntityCert::try_from(&cert)
        .map_err(|err| format!("parse {}: {err}", cert_path.display()))?;
    let serial = parsed.serial().to_vec();
    let name = parsed
        .valid_dns_names()
        .next()
        .unwrap_or_default()
        .to_owned();

    let crl_path = out.join(CRL_FILE);
    let mut entries = match std::fs::read(&crl_path) {
        Ok(file) => parse_crls(&file)
            .and_then(|crls| revoked_entries(&crls))
            .map_err(|err| format!("{}: {err}", crl_path.display()))?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(err) => return Err(format!("read {}: {err}", crl_path.display())),
    };
    let newly = entries.iter().all(|(revoked, _)| *revoked != serial);
    if newly {
        entries.push((serial.clone(), UnixTime::now()));
        let crl = sign_crl(&ca_key, &entries)?;
        replace_file(&crl_path, crl.as_bytes(), 0o644)?;
    }
    let moved = match named {
        Some(dir) => {
            let revoked_dir = out.join(REVOKED_DIR);
            if !revoked_dir.is_dir() {
                create_private_dir(&revoked_dir, false)?;
            }
            let to = revoked_dir.join(format!("{target}-{}", hex(&serial)));
            std::fs::rename(&dir, &to)
                .map_err(|err| format!("move {} to {}: {err}", dir.display(), to.display()))?;
            Some(to)
        }
        None => None,
    };
    let crl =
        std::fs::read(&crl_path).map_err(|err| format!("read {}: {err}", crl_path.display()))?;
    let mut dirs = std::fs::read_dir(out)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|err| format!("list {}: {err}", out.display()))?;
    dirs.sort_by_key(std::fs::DirEntry::file_name);
    let mut updated = Vec::new();
    for entry in dirs {
        let identity = entry.file_name().to_str().is_some_and(is_identity_name);
        if !identity || !entry.path().is_dir() {
            continue;
        }
        let path = entry.path().join(CRL_FILE);
        if std::fs::read(&path).ok().as_deref() != Some(crl.as_slice()) {
            replace_file(&path, &crl, 0o644)?;
            updated.push(entry.path());
        }
    }
    Ok(RevokedCertificate {
        name,
        serial: hex(&serial),
        newly,
        revoked: entries.len(),
        moved,
        updated,
    })
}

/// A CRL in PEM, signed by the CA key, that revokes `entries` (serial number and time). The
/// CRL number counts the revocations, which only accumulate.
fn sign_crl(ca_key: &KeyPair, entries: &[(Vec<u8>, UnixTime)]) -> Result<String, String> {
    let epoch = date_time_ymd(1970, 1, 1);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    CertificateRevocationListParams {
        this_update: epoch + now,
        next_update: epoch + now + CA_LIFETIME,
        crl_number: SerialNumber::from(entries.len() as u64 + 1),
        issuing_distribution_point: None,
        revoked_certs: entries
            .iter()
            .map(|(serial, at)| RevokedCertParams {
                serial_number: SerialNumber::from_slice(serial),
                revocation_time: epoch + Duration::from_secs(at.as_secs()),
                reason_code: None,
                invalidity_date: None,
            })
            .collect(),
        key_identifier_method: KeyIdMethod::Sha256,
    }
    .signed_by(&Issuer::new(ca_params(), ca_key))
    .and_then(|crl| crl.pem())
    .map_err(|err| format!("sign the CRL: {err}"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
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

/// Replaces `path` with `contents` in one rename, so a process rereading it never sees part of
/// a file.
fn replace_file(path: &Path, contents: &[u8], mode: u32) -> Result<(), String> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let staging = path.with_file_name(format!(".{name}.tmp"));
    match std::fs::remove_file(&staging) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(format!("remove {}: {err}", staging.display())),
    }
    write_new(&staging, contents, mode)?;
    std::fs::rename(&staging, path).map_err(|err| format!("replace {}: {err}", path.display()))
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

    #[test]
    fn revocations_reach_every_identity_and_only_valid_growing_lists_apply() {
        let temp = tempfile::tempdir().unwrap();
        let out = temp.path().join("tls");
        create_peer_certificates(&out).unwrap();
        let node = |id: u64| out.join(format!("node-{id}"));
        let cert = |dir: &Path| CertificateDer::from_pem_file(dir.join(CERT_FILE)).unwrap();
        // A new CA starts with an empty list, copied into every identity directory.
        let empty = std::fs::read(out.join(CRL_FILE)).unwrap();
        for dir in [node(1), node(2), node(3), out.join("gateway")] {
            assert_eq!(std::fs::read(dir.join(CRL_FILE)).unwrap(), empty);
        }
        let third = PeerTls::load(&node(3), PeerIdentity::Node(3), &STORAGE_NODES).unwrap();
        assert_eq!(third.revoked(), Some(0));
        let first_cert = cert(&node(1));
        assert!(!third.revokes(&first_cert));

        let done = revoke_peer_certificate(&out, "node-2").unwrap();
        assert_eq!(
            (done.name.as_str(), done.newly, done.revoked),
            ("node-2.hourwing", true, 1)
        );
        let moved = done.moved.clone().unwrap();
        assert!(moved.starts_with(out.join(REVOKED_DIR)) && !node(2).exists());
        assert_eq!(done.updated, [out.join("gateway"), node(1), node(3)]);
        let crl = std::fs::read(out.join(CRL_FILE)).unwrap();
        for dir in &done.updated {
            assert_eq!(std::fs::read(dir.join(CRL_FILE)).unwrap(), crl);
        }

        // A running process applies the list when it rereads it.
        third.reload();
        assert_eq!(third.revoked(), Some(1));
        let old = cert(&moved);
        assert!(third.revokes(&old) && !third.revokes(&first_cert));

        // The revoked identity cannot start once it sees the list; its replacement can.
        std::fs::copy(out.join(CRL_FILE), moved.join(CRL_FILE)).unwrap();
        let err = PeerTls::load(&moved, PeerIdentity::Node(2), &STORAGE_NODES)
            .err()
            .unwrap();
        assert!(
            err.contains("revokes the certificate of node-2.hourwing"),
            "{err}"
        );
        assert_eq!(create_peer_certificates(&out).unwrap(), [node(2)]);
        assert_eq!(std::fs::read(node(2).join(CRL_FILE)).unwrap(), crl);
        PeerTls::load(&node(2), PeerIdentity::Node(2), &STORAGE_NODES).unwrap();

        // Revoking the same certificate again, here by its file, changes nothing.
        let old_file = moved.join(CERT_FILE);
        let again = revoke_peer_certificate(&out, old_file.to_str().unwrap()).unwrap();
        assert!(!again.newly && again.moved.is_none() && again.updated.is_empty());
        assert_eq!(std::fs::read(out.join(CRL_FILE)).unwrap(), crl);

        // All Hourwing CAs share one name. A list of another cluster's CA is refused at
        // startup and when reread, and the list in force stays.
        let other = temp.path().join("other");
        create_peer_certificates(&other).unwrap();
        revoke_peer_certificate(&other, "node-1").unwrap();
        std::fs::copy(other.join(CRL_FILE), node(1).join(CRL_FILE)).unwrap();
        let err = PeerTls::load(&node(1), PeerIdentity::Node(1), &STORAGE_NODES)
            .err()
            .unwrap();
        assert!(err.contains("crl.pem: does not verify"), "{err}");
        std::fs::copy(other.join(CRL_FILE), node(3).join(CRL_FILE)).unwrap();
        third.reload();
        assert_eq!(third.revoked(), Some(1));
        assert!(third.revokes(&old));

        // A later list must keep every revocation in force; a removed file keeps them too.
        revoke_peer_certificate(&out, "gateway").unwrap();
        third.reload();
        assert_eq!(third.revoked(), Some(2));
        std::fs::write(node(3).join(CRL_FILE), &crl).unwrap();
        third.reload();
        assert_eq!(third.revoked(), Some(2));
        std::fs::remove_file(node(3).join(CRL_FILE)).unwrap();
        third.reload();
        assert_eq!(third.revoked(), Some(2));

        // Only certificates of this CA can be revoked by it, and not the CA itself.
        let foreign = other.join("node-2").join(CERT_FILE);
        assert!(revoke_peer_certificate(&out, foreign.to_str().unwrap()).is_err());
        let own_ca = out.join(CA_FILE);
        assert!(revoke_peer_certificate(&out, own_ca.to_str().unwrap()).is_err());
        assert!(revoke_peer_certificate(&out, "node-9").is_err());
    }

    #[test]
    fn isolated_restore_tls_verification_rejects_source_ca_mixed_ca_mismatch_and_ca_key() {
        let temp = tempfile::tempdir().unwrap();
        let src_dir = temp.path().join("src-ca");
        let new_dir = temp.path().join("new-ca");
        let third_dir = temp.path().join("third-ca");
        create_peer_certificates(&src_dir).unwrap();
        create_peer_certificates(&new_dir).unwrap();
        create_peer_certificates(&third_dir).unwrap();

        let src_n1 = inspect_peer_tls_fingerprints(&src_dir.join("node-1")).unwrap();
        let src_n2 = inspect_peer_tls_fingerprints(&src_dir.join("node-2")).unwrap();
        let src_n3 = inspect_peer_tls_fingerprints(&src_dir.join("node-3")).unwrap();
        assert_eq!(src_n1.ca_sha256, src_n2.ca_sha256);
        assert_ne!(src_n1.leaf_spki_sha256, src_n2.leaf_spki_sha256);
        let src_spkis = BTreeMap::from([
            (1u64, src_n1.leaf_spki_sha256.clone()),
            (2u64, src_n2.leaf_spki_sha256.clone()),
            (3u64, src_n3.leaf_spki_sha256.clone()),
        ]);

        // Fresh independent CA succeeds.
        let ok =
            verify_isolated_restore_tls_dir(&new_dir, &[1, 2, 3], &src_n1.ca_sha256, &src_spkis)
                .expect("fresh CA should pass B2 isolation verification");
        assert_ne!(ok.ca_sha256, src_n1.ca_sha256);

        // Reusing source CA fails closed.
        let err =
            verify_isolated_restore_tls_dir(&src_dir, &[1, 2, 3], &src_n1.ca_sha256, &src_spkis)
                .unwrap_err();
        assert!(err.contains("reuses source cluster CA"), "err={err}");

        // Copying ca.key into node-1 fails closed.
        std::fs::copy(
            new_dir.join(CA_KEY_FILE),
            new_dir.join("node-1").join(CA_KEY_FILE),
        )
        .unwrap();
        let err =
            verify_isolated_restore_tls_dir(&new_dir, &[1, 2, 3], &src_n1.ca_sha256, &src_spkis)
                .unwrap_err();
        assert!(err.contains(CA_KEY_FILE), "err={err}");
        std::fs::remove_file(new_dir.join("node-1").join(CA_KEY_FILE)).unwrap();

        // Mixed CA (node-3 from third_dir) fails closed.
        let mixed_dir = temp.path().join("mixed-ca");
        create_peer_certificates(&mixed_dir).unwrap();
        for f in [CA_FILE, CERT_FILE, KEY_FILE, CRL_FILE] {
            std::fs::copy(
                third_dir.join("node-3").join(f),
                mixed_dir.join("node-3").join(f),
            )
            .unwrap();
        }
        let err =
            verify_isolated_restore_tls_dir(&mixed_dir, &[1, 2, 3], &src_n1.ca_sha256, &src_spkis)
                .unwrap_err();
        assert!(err.contains("mixed CAs"), "err={err}");

        // Node cert mismatch (node-1 cert/key placed in node-2) fails closed.
        let swap_dir = temp.path().join("swap-ca");
        create_peer_certificates(&swap_dir).unwrap();
        for f in [CERT_FILE, KEY_FILE] {
            std::fs::copy(
                swap_dir.join("node-1").join(f),
                swap_dir.join("node-2").join(f),
            )
            .unwrap();
        }
        assert!(verify_isolated_restore_tls_dir(
            &swap_dir,
            &[1, 2, 3],
            &src_n1.ca_sha256,
            &src_spkis
        )
        .is_err());

        // Replacing node-1/key.pem with source cluster node-1/key.pem fails closed.
        let src_key_dir = temp.path().join("src-key-mix");
        create_peer_certificates(&src_key_dir).unwrap();
        std::fs::copy(
            src_dir.join("node-1").join(KEY_FILE),
            src_key_dir.join("node-1").join(KEY_FILE),
        )
        .unwrap();
        let err = verify_isolated_restore_tls_dir(
            &src_key_dir,
            &[1, 2, 3],
            &src_n1.ca_sha256,
            &src_spkis,
        )
        .unwrap_err();
        assert!(err.contains("public key does not match"), "err={err}");

        // Replacing node-1/key.pem with sibling node-2/key.pem fails closed.
        let sibling_key_dir = temp.path().join("sibling-key-mix");
        create_peer_certificates(&sibling_key_dir).unwrap();
        std::fs::copy(
            sibling_key_dir.join("node-2").join(KEY_FILE),
            sibling_key_dir.join("node-1").join(KEY_FILE),
        )
        .unwrap();
        let err = verify_isolated_restore_tls_dir(
            &sibling_key_dir,
            &[1, 2, 3],
            &src_n1.ca_sha256,
            &src_spkis,
        )
        .unwrap_err();
        assert!(err.contains("public key does not match"), "err={err}");

        // Replacing gateway/key.pem with source cluster gateway/key.pem fails closed.
        let gw_key_dir = temp.path().join("gw-key-mix");
        create_peer_certificates(&gw_key_dir).unwrap();
        std::fs::copy(
            src_dir.join("gateway").join(KEY_FILE),
            gw_key_dir.join("gateway").join(KEY_FILE),
        )
        .unwrap();
        let err =
            verify_isolated_restore_tls_dir(&gw_key_dir, &[1, 2, 3], &src_n1.ca_sha256, &src_spkis)
                .unwrap_err();
        assert!(err.contains("public key does not match"), "err={err}");

        // Matching cert+key pair signed by a different CA than ca.pem fails closed.
        let wrong_ca_dir = temp.path().join("wrong-ca-sig");
        create_peer_certificates(&wrong_ca_dir).unwrap();
        for f in [CERT_FILE, KEY_FILE] {
            std::fs::copy(
                third_dir.join("node-1").join(f),
                wrong_ca_dir.join("node-1").join(f),
            )
            .unwrap();
        }
        assert!(verify_isolated_restore_tls_dir(
            &wrong_ca_dir,
            &[1, 2, 3],
            &src_n1.ca_sha256,
            &src_spkis
        )
        .is_err());
    }
}
