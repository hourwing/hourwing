use crate::{Cur, ProtoError};

pub(crate) fn metric_kind(kind: u64) -> &'static str {
    match kind {
        1 => "counter",
        2 => "gauge",
        3 => "histogram",
        4 => "gaugehistogram",
        5 => "summary",
        6 => "info",
        7 => "stateset",
        _ => "unknown",
    }
}

/// Metadata advertised by a remote-write sender for a metric family.
#[derive(Clone, Copy, Debug)]
pub struct MetricMetadata<'a> {
    pub family: &'a str,
    pub kind: &'static str,
    pub help: &'a str,
    pub unit: &'a str,
}

impl<'a> MetricMetadata<'a> {
    pub(crate) fn decode(body: &'a [u8]) -> Result<Self, ProtoError> {
        let mut cursor = Cur { b: body, p: 0 };
        let mut record = Self {
            family: "",
            kind: "unknown",
            help: "",
            unit: "",
        };
        while !cursor.eof() {
            match cursor.key()? {
                (1, 0) => {
                    record.kind = metric_kind(cursor.varint()?);
                }
                (2, 2) => record.family = cursor.string()?,
                (4, 2) => record.help = cursor.string()?,
                (5, 2) => record.unit = cursor.string()?,
                (1 | 2 | 4 | 5, _) => {
                    return Err(ProtoError("wrong wire type for MetricMetadata field"))
                }
                (_, wire) => cursor.skip(wire)?,
            }
        }
        if record.family.is_empty() {
            return Err(ProtoError("empty metric family name"));
        }
        Ok(record)
    }
}
