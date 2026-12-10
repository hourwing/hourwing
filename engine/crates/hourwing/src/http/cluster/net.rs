//! Authenticated, bounded one-request connections on a separate member socket.

use super::config::{index, Config, MEMBERS};
use bytes::Bytes;
use hourwing::cluster_store::{Member, MAX_RAW_BYTES};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::timeout;

const MAGIC: &[u8; 8] = b"HWCLSTR1";
const MSG_LIMIT: usize = 64 << 10;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(10);
const REPLY_TIMEOUT: Duration = Duration::from_secs(90);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

struct Frame {
    label: &'static [u8],
    max_body: usize,
}

const REQUEST: Frame = Frame {
    label: b"request",
    max_body: MAX_RAW_BYTES,
};
const RESPONSE: Frame = Frame {
    label: b"response",
    max_body: crate::http::MAX_DECODED,
};

pub(super) struct Session {
    stream: TcpStream,
    key: [u8; 32],
    transcript: [u8; 32],
}

pub(super) struct ConnectError {
    pub unreachable: bool,
    pub error: io::Error,
}

impl From<io::Error> for ConnectError {
    fn from(error: io::Error) -> Self {
        Self {
            unreachable: false,
            error,
        }
    }
}

impl Session {
    pub async fn connect(config: &Config, peer: Member) -> Result<Self, ConnectError> {
        let remote = config.address(peer);
        let mut local = config.address(config.member);
        local.set_port(0);
        let socket = if remote.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        if local.is_ipv4() != remote.is_ipv4() {
            return Err(invalid("private address family differs between peers").into());
        }
        socket.bind(local)?;
        let stream = timeout(CONNECT_TIMEOUT, socket.connect(remote))
            .await
            .unwrap_or_else(|_| Err(timed_out("private peer connect")))
            .map_err(|error| ConnectError {
                unreachable: matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::HostUnreachable
                        | io::ErrorKind::NetworkUnreachable
                ),
                error,
            })?;
        stream.set_nodelay(true)?;
        Ok(timeout(
            HANDSHAKE_TIMEOUT,
            Self::client_handshake(stream, config, peer),
        )
        .await
        .map_err(|_| timed_out("private peer handshake"))??)
    }

    async fn client_handshake(
        mut stream: TcpStream,
        config: &Config,
        peer: Member,
    ) -> io::Result<Self> {
        let key = *config
            .key(peer)
            .ok_or_else(|| invalid("unknown private peer"))?;
        let mut hello = [0; 42];
        hello[..8].copy_from_slice(MAGIC);
        hello[8] = index(config.member) as u8;
        hello[9] = index(peer) as u8;
        random(&mut hello[10..])?;
        stream.write_all(&hello).await?;
        let mut challenge = [0; 64];
        stream.read_exact(&mut challenge).await?;
        let transcript = transcript(config, &hello, &challenge[..32]);
        verify(&sign(&key, b"server", &transcript, &[]), &challenge[32..])?;
        stream
            .write_all(&sign(&key, b"client", &transcript, &[]))
            .await?;
        Ok(Self {
            stream,
            key,
            transcript,
        })
    }

    pub async fn accept(
        stream: TcpStream,
        config: &Config,
        remote: SocketAddr,
    ) -> io::Result<(Self, Member)> {
        stream.set_nodelay(true)?;
        timeout(
            HANDSHAKE_TIMEOUT,
            Self::server_handshake(stream, config, remote),
        )
        .await
        .map_err(|_| timed_out("private member handshake"))?
    }

    async fn server_handshake(
        mut stream: TcpStream,
        config: &Config,
        remote: SocketAddr,
    ) -> io::Result<(Self, Member)> {
        let mut hello = [0; 42];
        stream.read_exact(&mut hello).await?;
        if &hello[..8] != MAGIC || hello[9] as usize != index(config.member) {
            return Err(invalid("invalid private member hello"));
        }
        let peer = *MEMBERS
            .get(hello[8] as usize)
            .ok_or_else(|| invalid("unknown member"))?;
        if remote.ip() != config.address(peer).ip() {
            return Err(invalid(
                "private peer source address does not match its identity",
            ));
        }
        let key = *config
            .key(peer)
            .ok_or_else(|| invalid("unknown private peer"))?;
        let mut challenge = [0; 64];
        random(&mut challenge[..32])?;
        let transcript = transcript(config, &hello, &challenge[..32]);
        challenge[32..].copy_from_slice(&sign(&key, b"server", &transcript, &[]));
        stream.write_all(&challenge).await?;
        let mut tag = [0; 32];
        stream.read_exact(&mut tag).await?;
        verify(&sign(&key, b"client", &transcript, &[]), &tag)?;
        Ok((
            Self {
                stream,
                key,
                transcript,
            },
            peer,
        ))
    }

    pub async fn call<Q: Serialize, R: DeserializeOwned>(
        mut self,
        request: &Q,
        body: &[u8],
        quick: bool,
        max_response_body: usize,
    ) -> io::Result<(R, Bytes)> {
        timeout(TRANSFER_TIMEOUT, self.send(REQUEST, request, body))
            .await
            .map_err(|_| timed_out("private request send"))??;
        let deadline = if quick {
            HANDSHAKE_TIMEOUT
        } else {
            REPLY_TIMEOUT
        };
        let frame = Frame {
            max_body: max_response_body,
            ..RESPONSE
        };
        timeout(deadline, self.receive(frame))
            .await
            .map_err(|_| timed_out("private response"))?
    }

    pub async fn request<Q: DeserializeOwned>(&mut self) -> io::Result<(Q, Bytes)> {
        timeout(TRANSFER_TIMEOUT, self.receive(REQUEST))
            .await
            .map_err(|_| timed_out("private request"))?
    }

    pub async fn respond<R: Serialize>(&mut self, response: &R, body: &[u8]) -> io::Result<()> {
        timeout(TRANSFER_TIMEOUT, self.send(RESPONSE, response, body))
            .await
            .map_err(|_| timed_out("private response send"))?
    }

    async fn send<T: Serialize>(&mut self, frame: Frame, value: &T, body: &[u8]) -> io::Result<()> {
        let meta = serde_json::to_vec(value).map_err(io::Error::other)?;
        if meta.len() > MSG_LIMIT || body.len() > frame.max_body {
            return Err(invalid("private frame exceeds size limit"));
        }
        let mut header = [0; 8];
        header[..4].copy_from_slice(&(meta.len() as u32).to_be_bytes());
        header[4..].copy_from_slice(&(body.len() as u32).to_be_bytes());
        let tag = sign(
            &self.key,
            frame.label,
            &self.transcript,
            &[&header, &meta, body],
        );
        self.stream.write_all(&header).await?;
        self.stream.write_all(&meta).await?;
        self.stream.write_all(body).await?;
        self.stream.write_all(&tag).await
    }

    async fn receive<T: DeserializeOwned>(&mut self, frame: Frame) -> io::Result<(T, Bytes)> {
        let mut header = [0u8; 8];
        self.stream.read_exact(&mut header).await?;
        let meta_len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
        let body_len = u32::from_be_bytes(header[4..].try_into().unwrap()) as usize;
        if meta_len == 0 || meta_len > MSG_LIMIT || body_len > frame.max_body {
            return Err(invalid("invalid private frame length"));
        }
        let mut meta = vec![0; meta_len];
        let mut body = vec![0; body_len];
        let mut tag = [0; 32];
        self.stream.read_exact(&mut meta).await?;
        self.stream.read_exact(&mut body).await?;
        self.stream.read_exact(&mut tag).await?;
        verify(
            &sign(
                &self.key,
                frame.label,
                &self.transcript,
                &[&header, &meta, &body],
            ),
            &tag,
        )?;
        let message = serde_json::from_slice(&meta).map_err(io::Error::other)?;
        Ok((message, Bytes::from(body)))
    }
}

fn random(out: &mut [u8]) -> io::Result<()> {
    File::open("/dev/urandom")?.read_exact(out)
}

fn transcript(config: &Config, hello: &[u8], nonce: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"hourwing private session v1\0");
    digest.update(config.topology);
    digest.update(hello);
    digest.update(nonce);
    digest.finalize().into()
}

fn sign(key: &[u8; 32], purpose: &[u8], transcript: &[u8; 32], data: &[&[u8]]) -> [u8; 32] {
    // HMAC-SHA256 with a fixed 32-byte key and SHA-256's 64-byte block size.
    let mut inner_pad = [0x36; 64];
    let mut outer_pad = [0x5c; 64];
    for (i, byte) in key.iter().enumerate() {
        inner_pad[i] ^= byte;
        outer_pad[i] ^= byte;
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(purpose);
    inner.update([0]);
    inner.update(transcript);
    for part in data {
        inner.update(part);
    }
    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner.finalize());
    outer.finalize().into()
}

fn verify(expected: &[u8; 32], actual: &[u8]) -> io::Result<()> {
    if actual.len() == expected.len()
        && expected
            .iter()
            .zip(actual)
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
    {
        Ok(())
    } else {
        Err(invalid("private peer authentication failed"))
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn timed_out(phase: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, phase)
}
