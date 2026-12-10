//! The HTTP handler can acknowledge a validated request only after its writer confirms it.
use super::S;
use hourwing::{decode_write_request, WriteProtocol};
use hourwing_engine::{metric_metadata::Updates, store::Batch, Error};
use std::future::Future;

pub(super) struct Confirmed(Option<hyper::header::HeaderValue>);

impl Confirmed {
    #[cfg(unix)]
    pub(super) fn with_commit(
        commit: &hourwing::cluster_store::CommitRecord,
    ) -> Result<Self, Error> {
        let json = serde_json::to_vec(commit).map_err(|e| Error::Failed(e.to_string().into()))?;
        let header = hyper::header::HeaderValue::from_bytes(&json)
            .map_err(|e| Error::Failed(e.to_string().into()))?;
        Ok(Self(Some(header)))
    }

    pub(super) fn add_headers(self, headers: &mut hyper::HeaderMap) {
        if let Some(proof) = self.0 {
            headers.insert("x-hourwing-commit-proof", proof);
        }
    }
}

pub(super) trait WritePath: Send + Sync + 'static {
    const WRITE_ONLY: bool = false;
    const ACCEPTS_V2: bool = true;
    const MAX_DECODED_BYTES: usize = super::MAX_DECODED;
    type Pending: Send + 'static;

    fn decode_and_append(
        &self,
        protocol: WriteProtocol,
        raw: &[u8],
    ) -> Result<(Self::Pending, usize, usize), Error> {
        let batch = decode_write_request(protocol, raw, None)?;
        let floats = batch.samples.len();
        let histograms = batch.n_samples() - floats;
        Ok((self.append(protocol, batch, raw)?, floats, histograms))
    }

    fn append(
        &self,
        protocol: WriteProtocol,
        batch: Batch<'_>,
        raw: &[u8],
    ) -> Result<Self::Pending, Error> {
        let _ = (protocol, batch, raw);
        Err(Error::Failed(
            "writer requires whole-request decoding".into(),
        ))
    }
    fn confirm(
        &self,
        pending: Self::Pending,
    ) -> impl Future<Output = Result<Confirmed, Error>> + Send;
}

impl WritePath for S {
    type Pending = Option<u64>;

    fn decode_and_append(
        &self,
        protocol: WriteProtocol,
        raw: &[u8],
    ) -> Result<(Self::Pending, usize, usize), Error> {
        let mut updates = Updates::default();
        let mut batch =
            decode_write_request(protocol, raw, Some(&mut |record| updates.push(record)))?;
        let floats = batch.samples.len();
        let histograms = batch.n_samples() - floats;
        let lsn = self.ingest(&mut batch)?;
        if updates.is_empty() {
            return Ok((lsn, floats, histograms));
        }
        if let Some(lsn) = lsn {
            self.wait_durable(lsn)?;
        }
        self.record_metric_metadata(&updates)?;
        Ok((None, floats, histograms))
    }

    async fn confirm(&self, lsn: Option<u64>) -> Result<Confirmed, Error> {
        if let Some(lsn) = lsn {
            self.wait_durable_async(lsn).await?;
        }
        Ok(Confirmed(None))
    }
}

#[cfg(unix)]
pub(super) struct OfflineReader;

#[cfg(unix)]
impl WritePath for OfflineReader {
    type Pending = std::convert::Infallible;

    fn decode_and_append(
        &self,
        _protocol: WriteProtocol,
        _raw: &[u8],
    ) -> Result<(Self::Pending, usize, usize), Error> {
        Err(Error::invalid("offline successor inspection is read-only"))
    }

    async fn confirm(&self, pending: Self::Pending) -> Result<Confirmed, Error> {
        match pending {}
    }
}

// Keep the in-process pair reference fixture.
#[cfg(test)]
mod pair;

#[cfg(unix)]
impl WritePath for hourwing::replica::SupervisedWriter {
    const WRITE_ONLY: bool = true;
    type Pending = hourwing::replica::Pending;

    fn append(
        &self,
        protocol: WriteProtocol,
        batch: Batch<'_>,
        raw: &[u8],
    ) -> Result<Self::Pending, Error> {
        drop(batch);
        self.append_with_protocol(protocol, raw)
    }

    async fn confirm(&self, pending: Self::Pending) -> Result<Confirmed, Error> {
        hourwing::replica::SupervisedWriter::confirm(self, pending)
            .await
            .map(|()| Confirmed(None))
    }
}

#[cfg(all(test, unix))]
mod process_tests;

#[cfg(unix)]
impl WritePath for hourwing::shards::ShardSet {
    type Pending = Confirmed;

    fn decode_and_append(
        &self,
        protocol: WriteProtocol,
        raw: &[u8],
    ) -> Result<(Self::Pending, usize, usize), Error> {
        let (floats, histograms) = self.write(protocol, raw, None)?;
        Ok((Confirmed(None), floats, histograms))
    }

    async fn confirm(&self, pending: Self::Pending) -> Result<Confirmed, Error> {
        Ok(pending)
    }
}
