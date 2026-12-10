//! The SAMPLES response defined by Prometheus `prompb/remote.proto`.

use crate::{
    append_labels, append_sample, append_series, histogram, label_len, message_len, put_varint,
    sample_len, series_body_len, varint_len, Cur, ProtoError, Sample, SampleValue,
};

const MAX_QUERIES: usize = 32;
const MAX_MATCHERS_PER_QUERY: usize = 64;
const RESPONSE_LIMIT: ReadError =
    ReadError::Limit("remote read response exceeds the encoded size limit");

#[derive(Debug)]
pub enum ReadError {
    Proto(ProtoError),
    Limit(&'static str),
    UnsupportedResponse,
}

impl From<ProtoError> for ReadError {
    fn from(error: ProtoError) -> Self {
        Self::Proto(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MatchType {
    Eq,
    Ne,
    Re,
    Nre,
}

#[derive(Debug)]
pub struct LabelMatcher<'a> {
    pub kind: MatchType,
    pub name: &'a str,
    pub value: &'a str,
}

#[derive(Debug, Default)]
pub struct Query<'a> {
    pub start_ms: i64,
    pub end_ms: i64,
    pub matchers: Vec<LabelMatcher<'a>>,
}

/// Decode queries in wire order and negotiate the SAMPLES response (enum value zero).
/// Protobuf allows repeated enums in both packed and unpacked representations.
pub fn decode_request(raw: &[u8]) -> Result<Vec<Query<'_>>, ReadError> {
    let mut cursor = Cur { b: raw, p: 0 };
    let mut queries = Vec::new();
    let mut offered = false;
    let mut samples = false;
    while !cursor.eof() {
        match cursor.key()? {
            (1, 2) => {
                if queries.len() == MAX_QUERIES {
                    return Err(ReadError::Limit("too many remote read queries"));
                }
                queries.push(decode_query(cursor.len_delim()?)?);
            }
            (2, 0) => {
                offered = true;
                samples |= cursor.varint()? == 0;
            }
            (2, 2) => {
                let mut packed = Cur {
                    b: cursor.len_delim()?,
                    p: 0,
                };
                while !packed.eof() {
                    offered = true;
                    samples |= packed.varint()? == 0;
                }
            }
            (1 | 2, _) => return Err(ProtoError("wrong wire type for ReadRequest field").into()),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    if offered && !samples {
        return Err(ReadError::UnsupportedResponse);
    }
    Ok(queries)
}

fn decode_query(raw: &[u8]) -> Result<Query<'_>, ReadError> {
    let mut cursor = Cur { b: raw, p: 0 };
    let mut query = Query::default();
    while !cursor.eof() {
        match cursor.key()? {
            (1, 0) => query.start_ms = cursor.varint()? as i64,
            (2, 0) => query.end_ms = cursor.varint()? as i64,
            (3, 2) => {
                if query.matchers.len() == MAX_MATCHERS_PER_QUERY {
                    return Err(ReadError::Limit("too many matchers in a remote read query"));
                }
                query.matchers.push(decode_matcher(cursor.len_delim()?)?);
            }
            // ReadHints are advisory. The request timestamps remain the read bounds.
            (4, 2) => validate_hints(cursor.len_delim()?)?,
            (1..=4, _) => return Err(ProtoError("wrong wire type for Query field").into()),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    if query.start_ms > query.end_ms {
        return Err(ProtoError("query start timestamp exceeds its end timestamp").into());
    }
    Ok(query)
}

fn validate_hints(raw: &[u8]) -> Result<(), ProtoError> {
    let mut cursor = Cur { b: raw, p: 0 };
    while !cursor.eof() {
        match cursor.key()? {
            (1 | 3 | 4 | 6 | 7, 0) => {
                cursor.varint()?;
            }
            (2 | 5, 2) => {
                cursor.string()?;
            }
            (1..=7, _) => return Err(ProtoError("wrong wire type for ReadHints field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    Ok(())
}

fn decode_matcher(raw: &[u8]) -> Result<LabelMatcher<'_>, ProtoError> {
    let mut cursor = Cur { b: raw, p: 0 };
    let mut kind = 0;
    let mut name = "";
    let mut value = "";
    while !cursor.eof() {
        match cursor.key()? {
            (1, 0) => kind = cursor.varint()?,
            (2, 2) => name = cursor.string()?,
            (3, 2) => value = cursor.string()?,
            (1..=3, _) => return Err(ProtoError("wrong wire type for LabelMatcher field")),
            (_, wire) => cursor.skip(wire)?,
        }
    }
    let kind = match kind {
        0 => MatchType::Eq,
        1 => MatchType::Ne,
        2 => MatchType::Re,
        3 => MatchType::Nre,
        _ => return Err(ProtoError("unknown label matcher type")),
    };
    Ok(LabelMatcher { kind, name, value })
}

/// Encodes one QueryResult at a time. Charges the full uncompressed wire size, including
/// QueryResult envelopes, before appending a series or an empty result.
pub struct SamplesResponse {
    response: Vec<u8>,
    result: Vec<u8>,
    max_bytes: usize,
}

impl SamplesResponse {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            response: Vec::new(),
            result: Vec::new(),
            max_bytes,
        }
    }

    pub fn push_series(
        &mut self,
        labels: &[(&[u8], &[u8])],
        timestamps: &[i64],
        values: &[f64],
    ) -> Result<(), ReadError> {
        let samples = timestamps
            .iter()
            .zip(values)
            .map(|(&timestamp, &value)| Sample { timestamp, value });
        let body = series_body_len(labels, samples.clone());
        self.check_size(self.result.len() + message_len(body))?;
        append_series(&mut self.result, labels, samples, body);
        Ok(())
    }

    /// Append a series containing floats, native histograms, or both. Validate
    /// and charge the complete wire size before changing the response.
    pub fn push_mixed_series(
        &mut self,
        labels: &[(&[u8], &[u8])],
        timestamps: &[i64],
        values: &[SampleValue],
    ) -> Result<(), ReadError> {
        if timestamps.len() != values.len() {
            return Err(
                ProtoError("remote read timestamps and values have different lengths").into(),
            );
        }
        let mut body = 0usize;
        for &(name, value) in labels {
            body = add_message_size(body, label_len(name, value))?;
        }
        // Keep the lengths of variable-sized histogram messages for the write pass.
        let mut histogram_lengths = Vec::new();
        for (&timestamp, value) in timestamps.iter().zip(values) {
            let len = match value {
                SampleValue::Float(value) => sample_len(&Sample {
                    timestamp,
                    value: *value,
                }),
                SampleValue::Histogram(h) => {
                    h.validate()?;
                    let len = histogram::sample_len(timestamp, h);
                    histogram_lengths.push(len);
                    len
                }
            };
            body = add_message_size(body, len)?;
            self.check_size(add_message_size(self.result.len(), body)?)?;
        }
        self.check_size(add_message_size(self.result.len(), body)?)?;

        self.result.push(0x0a);
        put_varint(&mut self.result, body as u64);
        append_labels(&mut self.result, labels);
        let mut histogram_lengths = histogram_lengths.into_iter();
        for (&timestamp, value) in timestamps.iter().zip(values) {
            match value {
                SampleValue::Float(value) => append_sample(
                    &mut self.result,
                    &Sample {
                        timestamp,
                        value: *value,
                    },
                ),
                SampleValue::Histogram(h) => {
                    self.result.push(0x22);
                    put_varint(&mut self.result, histogram_lengths.next().unwrap() as u64);
                    histogram::encode_sample(timestamp, h, &mut self.result);
                }
            }
        }
        Ok(())
    }

    pub fn finish_result(&mut self) -> Result<(), ReadError> {
        self.check_size(self.result.len())?;
        self.response.push(0x0a);
        put_varint(&mut self.response, self.result.len() as u64);
        self.response.extend_from_slice(&self.result);
        self.result.clear();
        Ok(())
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.response
    }

    fn check_size(&self, result_len: usize) -> Result<(), ReadError> {
        if add_message_size(self.response.len(), result_len)? > self.max_bytes {
            return Err(RESPONSE_LIMIT);
        }
        Ok(())
    }
}

fn add_message_size(total: usize, body: usize) -> Result<usize, ReadError> {
    total
        .checked_add(body)
        .and_then(|n| n.checked_add(1 + varint_len(body as u64)))
        .ok_or(RESPONSE_LIMIT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_limit_includes_result_envelopes() {
        let mut response = SamplesResponse::new(2);
        assert!(matches!(
            response.push_series(&[(b"a", b"b")], &[0], &[1.0]),
            Err(ReadError::Limit(_))
        ));
        response.finish_result().unwrap();
        assert!(matches!(response.finish_result(), Err(ReadError::Limit(_))));
        assert_eq!(response.into_bytes(), [0x0a, 0x00]);
    }
}
