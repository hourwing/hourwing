// SPDX-License-Identifier: Apache-2.0
//! Built-in raw `events.k8s.io/v1` Event deliveries for the opt-in
//! `--enable --native-example` CLI mode (against Snapshots by default, or
//! paired with Watch input via `import_with`).
//!
//! Uses only synthetic, embedded Kubernetes Event objects paired with the
//! existing authorized Pod snapshots through `Capture::import_native`.
//! Offset RFC3339 occurrence timestamps prove late events still attach to
//! the original Pod UID across same-name/same-socket replacement and leave
//! coverage gaps unresolved. Raw `note` text is discarded during projection,
//! and a `same_millisecond` witness is never a causal explanation.

use super::events::{Capture, NativeNotice, PodInput, Stamp};
use super::{OWNER, PODS, SOURCE};
use hourwing_cluster::entity_context::ContextError;

const EVENT_B: &[u8] = br#"{
  "apiVersion": "events.k8s.io/v1",
  "kind": "Event",
  "metadata": {
    "name": "checkout-pod.event-b",
    "uid": "event-b",
    "namespace": "prod",
    "resourceVersion": "b-2",
    "creationTimestamp": "1970-01-01T00:00:00Z",
    "annotations": {"example.hourwing.io/trace": "hidden-annotation-b"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "reportingController": "kubernetes.io/kubelet",
  "reportingInstance": "node-b",
  "regarding": {
    "apiVersion": "v1",
    "kind": "Pod",
    "namespace": "prod",
    "name": "checkout-pod",
    "uid": "pod-b",
    "resourceVersion": "p-b",
    "fieldPath": "spec.containers{server}"
  },
  "related": {"apiVersion": "v1", "kind": "Node", "name": "worker", "uid": "node-b"},
  "type": "Normal",
  "action": "Started",
  "reason": "Started",
  "note": "private-note-b: started replacement container on checkout-pod",
  "eventTime": "1970-01-01T00:00:00.030Z",
  "deprecatedSource": {},
  "deprecatedCount": 0,
  "deprecatedFirstTimestamp": null,
  "deprecatedLastTimestamp": null
}"#;

const EVENT_A_LATE: &[u8] = br#"{
  "apiVersion": "events.k8s.io/v1",
  "kind": "Event",
  "metadata": {
    "name": "checkout-pod.event-a",
    "uid": "event-a",
    "namespace": "prod",
    "resourceVersion": "z-9",
    "creationTimestamp": "1970-01-01T00:00:00Z",
    "annotations": {"example.hourwing.io/trace": "hidden-annotation-a"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "reportingController": "kubernetes.io/kubelet",
  "reportingInstance": "node-a",
  "regarding": {
    "apiVersion": "v1",
    "kind": "Pod",
    "namespace": "prod",
    "name": "checkout-pod",
    "uid": "pod-a",
    "resourceVersion": "p-a",
    "fieldPath": "spec.containers{server}"
  },
  "related": {"apiVersion": "v1", "kind": "Node", "name": "worker", "uid": "node-a"},
  "type": "Warning",
  "action": "Inspect",
  "reason": "Unhealthy",
  "note": "private-note-a: readiness probe failed before replacement",
  "eventTime": "1970-01-01T05:30:00.019123+05:30",
  "deprecatedSource": {},
  "deprecatedCount": 0,
  "deprecatedFirstTimestamp": null,
  "deprecatedLastTimestamp": null
}"#;

const EVENT_A_REPLAY: &[u8] = br#"{
  "apiVersion": "events.k8s.io/v1",
  "kind": "Event",
  "metadata": {
    "name": "checkout-pod.event-a",
    "uid": "event-a",
    "namespace": "prod",
    "resourceVersion": "z-9",
    "creationTimestamp": "1970-01-01T00:00:00Z",
    "annotations": {"example.hourwing.io/trace": "hidden-annotation-a-replay"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "reportingController": "kubernetes.io/kubelet",
  "reportingInstance": "node-a",
  "regarding": {
    "apiVersion": "v1",
    "kind": "Pod",
    "namespace": "prod",
    "name": "checkout-pod",
    "uid": "pod-a",
    "resourceVersion": "p-a",
    "fieldPath": "spec.containers{server}"
  },
  "related": {"apiVersion": "v1", "kind": "Node", "name": "worker", "uid": "node-a"},
  "type": "Warning",
  "action": "Inspect",
  "reason": "Unhealthy",
  "note": "private-note-a-replay: duplicate delivery with negative offset",
  "eventTime": "1969-12-31T20:30:00.019123-03:30",
  "deprecatedSource": {},
  "deprecatedCount": 0,
  "deprecatedFirstTimestamp": null,
  "deprecatedLastTimestamp": null
}"#;

const EVENT_GAP: &[u8] = br#"{
  "apiVersion": "events.k8s.io/v1",
  "kind": "Event",
  "metadata": {
    "name": "checkout-pod.event-gap",
    "uid": "event-gap",
    "namespace": "prod",
    "resourceVersion": "g",
    "creationTimestamp": "1970-01-01T00:00:00Z",
    "annotations": {"example.hourwing.io/trace": "hidden-annotation-gap"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "reportingController": "kubernetes.io/kubelet",
  "reportingInstance": "node-a",
  "regarding": {
    "apiVersion": "v1",
    "kind": "Pod",
    "namespace": "prod",
    "name": "checkout-pod",
    "uid": "pod-a",
    "resourceVersion": "p-a",
    "fieldPath": "spec.containers{server}"
  },
  "related": {"apiVersion": "v1", "kind": "Node", "name": "worker", "uid": "node-a"},
  "type": "Warning",
  "action": "Killing",
  "reason": "Killing",
  "note": "private-note-gap: stopping container during snapshot gap",
  "eventTime": "1970-01-01T01:00:00.025000+01:00",
  "deprecatedSource": {},
  "deprecatedCount": 0,
  "deprecatedFirstTimestamp": null,
  "deprecatedLastTimestamp": null
}"#;

const EVENT_SERIES: &[u8] = br#"{
  "apiVersion": "events.k8s.io/v1",
  "kind": "Event",
  "metadata": {
    "name": "checkout-pod.event-series",
    "uid": "event-series",
    "namespace": "prod",
    "resourceVersion": "s",
    "creationTimestamp": "1970-01-01T00:00:00Z",
    "annotations": {"example.hourwing.io/trace": "hidden-annotation-series"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "reportingController": "kubernetes.io/kubelet",
  "reportingInstance": "node-a",
  "regarding": {
    "apiVersion": "v1",
    "kind": "Pod",
    "namespace": "prod",
    "name": "checkout-pod",
    "uid": "pod-a",
    "resourceVersion": "p-a",
    "fieldPath": "spec.containers{server}"
  },
  "related": {"apiVersion": "v1", "kind": "Node", "name": "worker", "uid": "node-a"},
  "type": "Warning",
  "action": "BackOff",
  "reason": "BackOff",
  "note": "private-note-series: back-off restarting failed container",
  "eventTime": "1970-01-01T00:00:00.010000Z",
  "series": {
    "count": 4,
    "lastObservedTime": "1970-01-01T08:00:00.019000+08:00"
  },
  "deprecatedSource": {},
  "deprecatedCount": 0,
  "deprecatedFirstTimestamp": null,
  "deprecatedLastTimestamp": null
}"#;

pub const DELIVERIES: &[NativeNotice<'static>] = &[
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns: 31_000_123,
            precision_ns: 1,
        },
        clock_error_ns: 0,
        event: EVENT_B,
    },
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns: 35_000_100,
            precision_ns: 1,
        },
        clock_error_ns: 500,
        event: EVENT_A_LATE,
    },
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns: 60_000_000,
            precision_ns: 1_000_000,
        },
        clock_error_ns: 500,
        event: EVENT_A_REPLAY,
    },
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns: 61_000_000,
            precision_ns: 1_000_000,
        },
        clock_error_ns: 0,
        event: EVENT_GAP,
    },
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns: 62_000_000,
            precision_ns: 1_000_000,
        },
        clock_error_ns: 0,
        event: EVENT_SERIES,
    },
];

pub fn import_with(pods: PodInput<'_>) -> Result<Capture<'static>, ContextError> {
    Capture::import_native(OWNER, SOURCE, pods, DELIVERIES)
}

pub fn import() -> Result<Capture<'static>, ContextError> {
    import_with(PodInput::Snapshots(PODS))
}
