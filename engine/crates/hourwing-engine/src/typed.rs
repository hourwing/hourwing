//! Tagged sample records shared by typed WAL frames and typed part pages.
//! Float: tag 0, signed timestamp varint, IEEE-754 bits.
//! Histogram: tag 1, unsigned byte length, canonical histogram sample with timestamp.
//! Tags 2 and 3 add a signed nonzero start timestamp varint immediately after the tag.

use crate::{Error, Result};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_remote::histogram::{
    decode_sample, decode_sample_timestamp, encode_sample, SampleValue,
};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) struct StoredValue {
    pub(crate) value: SampleValue,
    pub(crate) start_timestamp: i64,
}

impl From<f64> for StoredValue {
    fn from(value: f64) -> Self {
        Self {
            value: SampleValue::Float(value),
            start_timestamp: 0,
        }
    }
}

fn put_tag(out: &mut Vec<u8>, tag: u8, start_timestamp: i64) {
    if start_timestamp == 0 {
        out.push(tag);
    } else {
        out.push(tag | 2);
        put_varint(out, start_timestamp);
    }
}

pub(crate) fn put_float(out: &mut Vec<u8>, ts: i64, value: f64, start_timestamp: i64) {
    put_tag(out, 0, start_timestamp);
    put_varint(out, ts);
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_histogram(out: &mut Vec<u8>, encoded: &[u8], start_timestamp: i64) {
    put_tag(out, 1, start_timestamp);
    put_uvarint(out, encoded.len() as u64);
    out.extend_from_slice(encoded);
}

pub(crate) fn put_sample(out: &mut Vec<u8>, scratch: &mut Vec<u8>, ts: i64, sample: &StoredValue) {
    match &sample.value {
        SampleValue::Float(value) => put_float(out, ts, *value, sample.start_timestamp),
        SampleValue::Histogram(value) => {
            scratch.clear();
            encode_sample(ts, value, scratch);
            put_histogram(out, scratch, sample.start_timestamp);
        }
    }
}

enum SamplePayload<'a> {
    Float(i64, &'a [u8]),
    Histogram(&'a [u8]),
}

fn read_record<'a>(r: &mut Reader<'a>, allow_starts: bool) -> Result<(i64, SamplePayload<'a>)> {
    let tag = r.u8()?;
    let start_timestamp = match tag {
        0 | 1 => 0,
        2 | 3 if allow_starts => {
            let start = r.varint()?;
            if start == 0 {
                return Err(Error::corrupt("zero start timestamp in tagged sample"));
            }
            start
        }
        _ => return Err(Error::corrupt("unknown sample value tag")),
    };
    let payload = if tag & 1 == 0 {
        SamplePayload::Float(r.varint()?, r.bytes(8)?)
    } else {
        let len = usize::try_from(r.uvarint()?).map_err(|_| Error::corrupt("histogram length"))?;
        SamplePayload::Histogram(r.bytes(len)?)
    };
    Ok((start_timestamp, payload))
}

pub(crate) fn read_sample(r: &mut Reader<'_>, allow_starts: bool) -> Result<(i64, StoredValue)> {
    let (start_timestamp, payload) = read_record(r, allow_starts)?;
    let (ts, value) = match payload {
        SamplePayload::Float(ts, bytes) => (
            ts,
            SampleValue::Float(f64::from_le_bytes(bytes.try_into().unwrap())),
        ),
        SamplePayload::Histogram(bytes) => {
            let (ts, histogram) = decode_sample(bytes)
                .map_err(|e| Error::corrupt(format!("invalid stored histogram: {e:?}")))?;
            (ts, SampleValue::Histogram(Arc::new(histogram)))
        }
    };
    Ok((
        ts,
        StoredValue {
            value,
            start_timestamp,
        },
    ))
}

pub(crate) fn read_sample_timestamp(r: &mut Reader<'_>, allow_starts: bool) -> Result<i64> {
    match read_record(r, allow_starts)?.1 {
        SamplePayload::Float(ts, _) => Ok(ts),
        SamplePayload::Histogram(bytes) => decode_sample_timestamp(bytes)
            .map_err(|e| Error::corrupt(format!("invalid stored histogram: {e:?}"))),
    }
}
