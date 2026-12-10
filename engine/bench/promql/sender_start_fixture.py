"""Explicit PrometheusProto scrape exposition with distinct counter epochs."""
import native_histogram_wire as wire
import sender_fixture as base


COUNTER = "sender_start_events_total"
EXP = "sender_start_exponential"
CUSTOM = "sender_start_custom"
NAMES = (COUNTER, EXP, CUSTOM)
OFFSETS = {COUNTER: (-607, 311), EXP: (-659, 443), CUSTOM: (-727, 571)}
FEATURES = "st-storage,use-start-timestamps,promql-experimental-functions"


def start(name, times, stage):
    early, reset = OFFSETS[name]
    return times[0] + early if stage < 2 else times[1] + reset


def stamp(ms):
    seconds, millis = divmod(ms, 1000)
    return wire.uint(1, seconds) + wire.uint(2, millis * 1_000_000)


def counter(ts, st, stage):
    point = wire.double(1, 10 * (stage + 1)) + wire.message(3, stamp(st))
    return base.family(COUNTER, 0, wire.message(3, point) + wire.uint(6, ts))


def field(data, want):
    value, = (raw for tag, _, raw in wire.fields(data) if tag == want)
    return value


def histogram(name, ts, st, exposition):
    _, pos = wire.take_varint(exposition, 0)
    hist = field(field(exposition[pos:], 4), 7)
    hist += wire.message(15, stamp(st))
    return base.family(name, 4, wire.message(7, hist) + wire.uint(6, ts))


def scrape(path, times, stage):
    ts = times[stage]
    if path == "/native":
        return counter(ts, start(COUNTER, times, stage), stage) + histogram(
            EXP, ts, start(EXP, times, stage), base.exponential(base.EXP, ts, stage + 1))
    return histogram(CUSTOM, ts, start(CUSTOM, times, stage),
                     base.exposition("/classic", ts, stage))


def check(name, kind, point, times):
    ts = point["timestamp_ms"]
    if ts not in times:
        raise ValueError(f"unexpected wire timestamp {ts}")
    stage = times.index(ts)
    wanted = start(name, times, stage)
    if not 0 < wanted < ts or point["start_timestamp_ms"] != wanted:
        raise ValueError(f"{name}@{ts}: start timestamp {point['start_timestamp_ms']}, expected {wanted}")
    if name == COUNTER:
        if kind != "samples" or point["value"] != base.bits(10 * (stage + 1)):
            raise ValueError(f"{name}@{ts}: not the expected float counter sample")
    else:
        fixture_name = base.EXP if name == EXP else base.CLASSIC
        base.check_point(fixture_name, None, stage, kind, point)
