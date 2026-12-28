// SPDX-License-Identifier: Apache-2.0
//! Project individual events.k8s.io/v1 objects without trusting JSON for
//! the issuer, tenant, sample clock or delivery time.

use super::{
    Capture, EntityScope, Event, Exceeded, Forbidden, InvalidInput, Level, Limit, Metadata, Notice,
    Pod, PodInput, Result, Series, Stamp, MAX_NOTICES,
};
use regex::Regex;
use serde::de::{value::MapAccessDeserializer, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::borrow::Cow;
use std::marker::PhantomData;
use std::sync::LazyLock;

/// One original Event object, authenticated out of band by the host. Bind
/// each delivery independently, including replays. `observed` is on the
/// sample clock. `clock_error_ns` bounds the producer's absolute clock error.
#[derive(Clone, Copy)]
pub struct NativeNotice<'a> {
    pub owner: EntityScope<'a>,
    pub source_id: u32,
    pub observed: Stamp,
    pub clock_error_ns: u64,
    pub event: &'a [u8],
}

impl<'a> Capture<'a> {
    /// Bind both inputs to the same trusted owner and source. As with
    /// `import`, supply the current grant separately on every read.
    /// Raw bytes (including notes) and deliveries count before deduplication.
    /// Both Event clocks require RFC3339 with 0, 3 or 6 fractional digits
    /// and a known offset (Z or ±HH:MM). Reports use the corresponding UTC
    /// instant and original precision. The host retains the original JSON
    /// if it needs the spelling of a particular delivery's offset.
    ///
    /// ```ignore
    /// let delivery = NativeNotice {
    ///     owner, source_id, event: event_json, clock_error_ns: 500,
    ///     observed: Stamp { unix_ns: observed_ns, precision_ns: 1 },
    /// };
    /// let capture = Capture::import_native(owner, source_id, PodInput::Watch(watch), &[delivery])?;
    /// ```
    pub fn import_native(
        owner: EntityScope<'a>,
        source_id: u32,
        pods: PodInput<'_>,
        deliveries: &[NativeNotice<'_>],
    ) -> Result<Self> {
        if deliveries.len() > MAX_NOTICES {
            return Err(Exceeded(Limit::Fanout));
        }
        let bytes = deliveries
            .iter()
            .fold(0usize, |sum, d| sum.saturating_add(d.event.len()));
        pods.check(owner, source_id, bytes)?;
        let mut notices = Vec::with_capacity(deliveries.len());
        for d in deliveries {
            if d.owner != owner || d.source_id != source_id {
                return Err(Forbidden);
            }
            let Object(raw): Object<WireEvent> =
                serde_json::from_slice(d.event).map_err(|_| InvalidInput)?;
            notices.push(Notice {
                source_id: d.source_id,
                scope: d.owner.scope,
                cluster: Cow::Borrowed(d.owner.cluster.ok_or(Forbidden)?),
                observed: d.observed,
                clock_error_ns: d.clock_error_ns,
                event: raw.project()?,
            });
        }
        Self::from_notices(owner, source_id, pods, notices)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WireEvent {
    api_version: String,
    kind: String,
    metadata: Object<Metadata>,
    regarding: Object<Pod>,
    event_time: String,
    #[serde(rename = "type")]
    level: Level,
    reason: String,
    series: Option<Object<WireSeries>>,
    // The API can emit empty compatibility fields. Never silently discard
    // a legacy aggregate or fall back to one of its timestamps.
    #[serde(default)]
    deprecated_count: i32,
    #[serde(default, rename = "deprecatedFirstTimestamp")]
    _first: (),
    #[serde(default, rename = "deprecatedLastTimestamp")]
    _last: (),
    #[serde(rename = "deprecatedSource")]
    _source: Option<IgnoredAny>,
    #[serde(rename = "reportingController")]
    _controller: Option<IgnoredAny>,
    #[serde(rename = "reportingInstance")]
    _instance: Option<IgnoredAny>,
    #[serde(rename = "action")]
    _action: Option<IgnoredAny>,
    #[serde(rename = "related")]
    _related: Option<IgnoredAny>,
    #[serde(rename = "note")]
    _note: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WireSeries {
    count: i32,
    last_observed_time: String,
}

impl WireEvent {
    fn project(self) -> Result<Event> {
        if self.deprecated_count != 0 {
            return Err(InvalidInput);
        }
        let series = match self.series {
            Some(Object(s)) => Some(Series {
                count: s.count,
                last_observed_time: event_stamp(&s.last_observed_time).ok_or(InvalidInput)?,
            }),
            None => None,
        };
        Ok(Event {
            api_version: self.api_version,
            kind: self.kind,
            metadata: self.metadata.0,
            regarding: self.regarding.0,
            event_time: event_stamp(&self.event_time).ok_or(InvalidInput)?,
            level: self.level,
            reason: self.reason,
            series,
            _note: None,
        })
    }
}

// Serde normally also accepts a positional array for a struct. Require
// JSON objects while keeping duplicate-field checks in the typed decoder.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> std::result::Result<Self, D::Error> {
        struct Fields<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Fields<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a Kubernetes object")
            }

            fn visit_map<M: MapAccess<'de>>(
                self,
                map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        de.deserialize_map(Fields(PhantomData))
    }
}

// Only accept explicit zones and the three exact precisions supported by
// Event evidence. Apply the offset before narrowing to signed UTC nanoseconds.
fn event_stamp(value: &str) -> Option<Stamp> {
    static FORMAT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"\A([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})",
            r"((?:\.[0-9]{3}(?:[0-9]{3})?)?)(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])\z"
        ))
        .expect("fixed Kubernetes Event timestamp pattern")
    });
    let (_, [year, month, day, hour, minute, second, fraction, zone]) =
        FORMAT.captures(value)?.extract();
    let (nanos, precision_ns) = match fraction.strip_prefix('.') {
        None => (0, 1_000_000_000),
        Some(digits) => {
            let precision = if digits.len() == 6 { 1_000 } else { 1_000_000 };
            (digits.parse::<u32>().ok()? * precision, precision)
        }
    };
    let offset_minutes = match zone {
        "Z" => 0,
        "-00:00" => return None, // unknown local offset
        _ => {
            let hours = zone[1..3].parse::<i128>().ok()?;
            let minutes = zone[4..].parse::<i128>().ok()?;
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            sign * (hours * 60 + minutes)
        }
    };
    // rcgen exposes time's calendar through an existing direct dependency.
    // Its constructor can panic on invalid dates, so only pass a constant.
    let local = rcgen::date_time_ymd(1970, 1, 1)
        .date()
        .replace_year(year.parse().ok()?)
        .ok()?
        .replace_month(month.parse::<u8>().ok()?.try_into().ok()?)
        .ok()?
        .replace_day(day.parse().ok()?)
        .ok()?
        .with_hms_nano(
            hour.parse().ok()?,
            minute.parse().ok()?,
            second.parse().ok()?,
            nanos,
        )
        .ok()?
        .assume_utc()
        .unix_timestamp_nanos();
    Some(Stamp {
        unix_ns: (local - offset_minutes * 60_000_000_000).try_into().ok()?,
        precision_ns,
    })
}
