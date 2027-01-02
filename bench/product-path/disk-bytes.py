#!/usr/bin/env python3
"""On-disk bytes per sample of Hourwing and VictoriaMetrics on the same real scrape data.

    disk-bytes.py HOURWING VM_BIN WORK [--node-exporter BIN] [--target HOST:PORT ...]
                  [--duration S] [--interval DUR] [--count-window S] [--settle-timeout S]
                  [--memory-mib MIB]

VM_BIN is a directory with `vmstorage-prod`, `vminsert-prod` and `vmselect-prod` from the
VictoriaMetrics cluster release and `vmagent-prod` from the vmutils release.

The probe starts, in WORK, a loopback Hourwing cluster of three storage processes with 32 tablets
and RF=2, and a VictoriaMetrics cluster of three vmstorage nodes behind vminsert with
`-replicationFactor=2` and vmselect. One vmagent scrapes real targets every --interval (default
15s) and remote-writes every sample to both: node_exporter when --node-exporter is given, the
`/metrics` of every Hourwing and VictoriaMetrics process in the test, vmagent itself and each
--target. vmagent sends no staleness markers, so both systems receive the same samples.

Every minute it records each system's disk use. After --duration seconds (default 4 hours) it
waits until vmagent has delivered everything and stops it. It counts the samples of the run in
both systems with `count_over_time` over consecutive --count-window windows (default 900 s, which
keeps each Hourwing query under its point budget) and once more over the whole run in
VictoriaMetrics, and lists the series of the run in both with `/api/v1/series`. It waits until
the windowed counts and the series agree. Then it lets each system finish its own background
work: Hourwing until no compaction ran for 30 seconds and nothing is staged, VictoriaMetrics until
no merge is active. It measures both, asks every vmstorage node for a forced merge, and measures
VictoriaMetrics again.

Disk use is the space allocated to every file under each process's data directory, by category:
Hourwing parts, WAL, series catalog and manifest (`catalog`), control-plane state and other
files; VictoriaMetrics data parts (`data/small`, `data/big`), the index (`data/indexdb`), caches
and other files. vmstorage writes its caches only when it stops, after the measurements. Bytes
per sample divide by the samples written once; both systems keep two copies, and `per_copy`
halves the figure. WORK/disk-bytes.json holds the
settings, the versions, the timeline, the counts and both measurements. The exit status is
nonzero when the counts disagree or a step fails. All processes share one host, disk and kernel.
"""
import argparse
import concurrent.futures
import http.client
import importlib.util
import json
import math
import os
import signal
import struct
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlencode

BENCH = Path(__file__).resolve().parent
if str(BENCH) not in sys.path:
    sys.path.insert(0, str(BENCH))
import capture_common
import wire
spec = importlib.util.spec_from_file_location('latency', BENCH / 'query-latency.py')
ql = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ql)

TABLETS = 32
ROUTE = '/r/large'
QUIET_S = 30
RW_HEADERS = {
    'Content-Type': 'application/x-protobuf',
    'Content-Encoding': 'snappy',
    'X-Prometheus-Remote-Write-Version': '0.1.0',
}

HWTBMAN2_MAGIC = b'HWTBMAN2'
HWTBMAN2_HEADER_BYTES = 64
HWTBMAN2_CRC_BYTES = 4
HWTBMAN2_TABLET_REF_BYTES = 40
HWTBMAN2_PACK_REF_BYTES = 32
HWTBMAN2_PACK_HEADER_BYTES = 53
HWTBMAN2_MAX_TABLETS = 1 << 16
HWTBMAN2_MAX_PACKS = 1 << 16
HWTBMAN2_MAX_ROOT_BYTES = (
    HWTBMAN2_HEADER_BYTES
    + HWTBMAN2_MAX_TABLETS * HWTBMAN2_TABLET_REF_BYTES
    + HWTBMAN2_MAX_PACKS * HWTBMAN2_PACK_REF_BYTES
    + HWTBMAN2_CRC_BYTES
)

_CRC32C_TABLE = []
for _crc_i in range(256):
    _crc_v = _crc_i
    for _ in range(8):
        _crc_v = (_crc_v >> 1) ^ 0x82F63B78 if (_crc_v & 1) else (_crc_v >> 1)
    _CRC32C_TABLE.append(_crc_v)


def crc32c(data):
    """Pure-Python Castagnoli CRC32C matching Rust `crc32c::crc32c`."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC32C_TABLE[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def parse_catalog_pack_name(name):
    """Parse `catalog-<16hex>-<16hex>.hwc` into `(generation, ordinal)`, or None."""
    if not (name.startswith('catalog-') and name.endswith('.hwc')):
        return None
    body = name[len('catalog-'):-len('.hwc')]
    parts = body.split('-')
    if len(parts) != 2:
        return None
    gen_hex, ord_hex = parts
    if any(len(part) != 16 or part == '0' * 16
           or any(ch not in '0123456789abcdef' for ch in part)
           for part in (gen_hex, ord_hex)):
        return None
    return int(gen_hex, 16), int(ord_hex, 16)


def parse_hwtbman2_manifest(manifest_path):
    """Decode and CRC32C-verify an HWTBMAN2 MANIFEST matching `manifest/v2.rs::decode_root`."""
    try:
        raw = Path(manifest_path).read_bytes()
    except FileNotFoundError:
        return {'exists': False, 'valid': False, 'error': 'manifest_missing', 'packs': {}}
    except OSError as exc:
        return {'exists': True, 'valid': False, 'error': f'manifest_read_error: {exc}', 'packs': {}}

    magic_raw = raw[:8]
    magic_str = magic_raw.decode('ascii', errors='replace')
    if len(raw) < HWTBMAN2_HEADER_BYTES + HWTBMAN2_CRC_BYTES or magic_raw != HWTBMAN2_MAGIC:
        return {
            'exists': True, 'valid': False,
            'error': 'invalid_hwtbman2_header', 'magic': magic_str, 'packs': {},
        }
    if len(raw) > HWTBMAN2_MAX_ROOT_BYTES:
        return {
            'exists': True, 'valid': False,
            'error': 'hwtbman2_root_too_large', 'magic': magic_str, 'packs': {},
        }
    content_end = len(raw) - HWTBMAN2_CRC_BYTES
    expected_crc = struct.unpack_from('<I', raw, content_end)[0]
    if crc32c(raw[:content_end]) != expected_crc:
        return {
            'exists': True, 'valid': False,
            'error': 'hwtbman2_crc_mismatch', 'magic': magic_str, 'packs': {},
        }
    generation, node_lsn, tablet_count, pack_count = struct.unpack_from('<QQII', raw, 8)
    meta_gen, meta_ord, meta_off, meta_len = struct.unpack_from('<QQQQ', raw, 32)
    expected_len = (
        HWTBMAN2_HEADER_BYTES
        + tablet_count * HWTBMAN2_TABLET_REF_BYTES
        + pack_count * HWTBMAN2_PACK_REF_BYTES
        + HWTBMAN2_CRC_BYTES
    )
    if (generation == 0 or meta_gen != generation or meta_ord == 0
            or meta_off != 0 or meta_len <= HWTBMAN2_PACK_HEADER_BYTES
            or tablet_count > HWTBMAN2_MAX_TABLETS
            or pack_count == 0 or pack_count > HWTBMAN2_MAX_PACKS
            or len(raw) != expected_len):
        return {
            'exists': True, 'valid': False,
            'error': 'hwtbman2_bounds_invalid', 'magic': magic_str, 'packs': {},
        }

    offset = HWTBMAN2_HEADER_BYTES
    tablets = {}
    for _ in range(tablet_count):
        tablet_id, t_gen, t_ord, t_off, t_len = struct.unpack_from('<QQQQQ', raw, offset)
        offset += HWTBMAN2_TABLET_REF_BYTES
        if (tablet_id in tablets or t_gen == 0 or t_gen > generation or t_ord == 0
                or t_len <= HWTBMAN2_PACK_HEADER_BYTES
                or (t_gen, t_ord) == (meta_gen, meta_ord)):
            return {
                'exists': True, 'valid': False,
                'error': 'hwtbman2_tablet_ref_invalid', 'magic': magic_str, 'packs': {},
            }
        tablets[tablet_id] = (t_gen, t_ord, t_off, t_len)

    meta_filename = f'catalog-{meta_gen:016x}-{meta_ord:016x}.hwc'
    packs_by_id = {}
    packs_by_name = {}
    for _ in range(pack_count):
        p_gen, p_ord, p_len, p_count = struct.unpack_from('<QQQQ', raw, offset)
        offset += HWTBMAN2_PACK_REF_BYTES
        pid = (p_gen, p_ord)
        if (p_gen == 0 or p_gen > generation or p_ord == 0
                or p_len == 0 or p_count == 0 or pid in packs_by_id):
            return {
                'exists': True, 'valid': False,
                'error': 'hwtbman2_pack_entry_invalid', 'magic': magic_str, 'packs': {},
            }
        filename = f'catalog-{p_gen:016x}-{p_ord:016x}.hwc'
        entry = {
            'filename': filename,
            'generation': p_gen,
            'ordinal': p_ord,
            'declared_len': p_len,
            'ref_count': p_count,
            'role': 'metadata_pack' if filename == meta_filename else 'data_pack',
        }
        packs_by_id[pid] = entry
        packs_by_name[filename] = entry

    meta_pack = packs_by_id.get((meta_gen, meta_ord))
    if meta_pack is None or meta_pack['ref_count'] != 1 or meta_off + meta_len > meta_pack['declared_len']:
        return {
            'exists': True, 'valid': False,
            'error': 'hwtbman2_metadata_pack_invalid', 'magic': magic_str, 'packs': {},
        }
    for t_gen, t_ord, t_off, t_len in tablets.values():
        t_pack = packs_by_id.get((t_gen, t_ord))
        if t_pack is None or t_off + t_len > t_pack['declared_len']:
            return {
                'exists': True, 'valid': False,
                'error': 'hwtbman2_tablet_pack_bounds_invalid', 'magic': magic_str, 'packs': {},
            }

    return {
        'exists': True,
        'valid': True,
        'error': None,
        'magic': magic_str,
        'generation': generation,
        'node_lsn': node_lsn,
        'tablet_count': tablet_count,
        'pack_count': pack_count,
        'metadata_pack': meta_filename,
        'metadata_ref_len': meta_len,
        'packs': packs_by_name,
    }


def hourwing_category(name):
    if name.endswith('.part') and name[:3] in ('l0-', 'l1-'):
        return 'parts'
    if name.startswith('wal-') and name.endswith('.log'):
        return 'wal'
    if name.startswith('catalog-') or name.startswith('MANIFEST'):
        return 'catalog'
    if name.startswith('raft'):
        return 'control_plane'
    return 'other'


def metadata_pack_name(manifest_path):
    """Return the dedicated metadata pack filename referenced by an HWTBMAN2 MANIFEST, or None."""
    try:
        head = Path(manifest_path).read_bytes()[:48]
    except OSError:
        return None
    if len(head) < 48 or head[:8] != b'HWTBMAN2':
        return None
    generation, ordinal = struct.unpack_from('<QQ', head, 32)
    if generation == 0 or ordinal == 0:
        return None
    return f'catalog-{generation:016x}-{ordinal:016x}.hwc'


def fixed_series_labels(count):
    """Deterministic realistic Prometheus scrape series (4-7 labels, ~125 B raw/series)."""
    families = [
        ('http_request_duration_seconds_bucket',
         lambda k: {
             'job': 'api-gateway', 'instance': f'10.24.{k // 256}.{(k % 256) + 1}:8080',
             'service': f'svc-{k % 16:02d}', 'handler': f'/api/v1/resource/{k % 24:02d}',
             'method': ('GET', 'POST', 'PUT', 'DELETE')[k % 4],
             'le': ('0.005', '0.01', '0.025', '0.05', '0.1', '0.25', '0.5', '1', '2.5', '5', '+Inf')[k % 11],
             'series_seq': str(k),
         }),
        ('http_requests_total',
         lambda k: {
             'job': 'api-gateway', 'instance': f'10.24.{k // 256}.{(k % 256) + 1}:8080',
             'service': f'svc-{k % 16:02d}', 'handler': f'/api/v1/resource/{k % 24:02d}',
             'method': ('GET', 'POST', 'PUT', 'DELETE')[k % 4],
             'code': ('200', '201', '204', '400', '404', '429', '500', '503')[k % 8],
             'series_seq': str(k),
         }),
        ('node_cpu_seconds_total',
         lambda k: {
             'job': 'node', 'instance': f'node-{k // 64:04d}.cluster.local:9100',
             'cpu': str(k % 32), 'mode': ('user', 'system', 'idle', 'iowait', 'irq', 'softirq', 'steal', 'nice')[k % 8],
             'region': ('us-east-1', 'us-west-2', 'eu-central-1', 'ap-east-1')[k % 4],
             'series_seq': str(k),
         }),
        ('node_disk_io_time_seconds_total',
         lambda k: {
             'job': 'node', 'instance': f'node-{k // 64:04d}.cluster.local:9100',
             'device': f'nvme{k % 4}n{(k // 4) % 2 + 1}',
             'mount': f'/var/lib/data-{k % 6}', 'fstype': ('ext4', 'xfs')[k % 2],
             'series_seq': str(k),
         }),
        ('node_network_receive_bytes_total',
         lambda k: {
             'job': 'node', 'instance': f'node-{k // 64:04d}.cluster.local:9100',
             'device': f'eth{k % 4}', 'role': ('storage', 'gateway', 'worker', 'ingress')[k % 4],
             'zone': f'az-{k % 3}', 'series_seq': str(k),
         }),
        ('go_gc_duration_seconds',
         lambda k: {
             'job': 'victoriametrics', 'instance': f'127.0.0.1:{8400 + (k % 16)}',
             'process': ('vmstorage', 'vminsert', 'vmselect', 'vmagent')[k % 4],
             'quantile': ('0', '0.25', '0.5', '0.75', '1')[k % 5],
             'version': 'v1.158.0', 'series_seq': str(k),
         }),
        ('hourwing_tablet_writes_total',
         lambda k: {
             'job': 'hourwing', 'instance': f'127.0.0.1:{9201 + (k % 3)}',
             'tablet': str((k % 32) + 1), 'role': ('primary', 'secondary')[k % 2],
             'outcome': ('acked', 'retried', 'coalesced')[k % 3], 'series_seq': str(k),
         }),
        ('container_memory_working_set_bytes',
         lambda k: {
             'job': 'kubelet', 'instance': f'worker-{k // 128:04d}:10250',
             'namespace': f'prod-ns-{k % 12:02d}', 'pod': f'app-{k % 32:02d}-pod-{k % 97:02d}',
             'container': ('app', 'sidecar', 'envoy', 'exporter')[k % 4], 'series_seq': str(k),
         }),
    ]
    out = []
    for idx in range(count):
        name, builder = families[idx % len(families)]
        labels = builder(idx // len(families))
        labels['__name__'] = name
        out.append(labels)
    return out


def encode_series_prefixes(series_list):
    """Pre-encode label sub-messages once for fast repeated scrape generation."""
    prefixes = []
    for labels in series_list:
        buf = bytearray()
        for key, val in sorted(labels.items()):
            buf += wire.field(1, wire.field(1, key.encode()) + wire.field(2, val.encode()))
        prefixes.append(bytes(buf))
    return prefixes


def build_scrape_batches(prefixes, timestamp_s, scrape_index, batch_size):
    """Build Snappy-encoded Remote Write 1.0 payloads for one scrape across all fixed series."""
    ts_encoded = b'\x10' + wire.varint(int(timestamp_s) * 1000)
    batches = []
    total = len(prefixes)
    for start in range(0, total, batch_size):
        raw = bytearray()
        end = min(total, start + batch_size)
        for idx in range(start, end):
            # Mix realistic monotonic counters (even) and oscillating gauges (odd).
            if idx % 2 == 0:
                val = float((scrape_index + 1) * (1 + (idx % 17)))
            else:
                val = round(50.0 + 15.0 * math.sin(0.1 * scrape_index + (idx % 31)), 3)
            sample = wire.field(2, b'\x09' + struct.pack('<d', val) + ts_encoded)
            raw += wire.field(1, prefixes[idx] + sample)
        batches.append(wire.snappy_literal(raw))
    return batches


def per_series(measured, series_count, category):
    """Allocated and apparent bytes per series (RF=2 and per copy) for one category."""
    if not series_count:
        return None
    entry = measured['categories'].get(category, {'allocated': 0, 'apparent': 0, 'files': 0})
    return {
        'allocated_total': entry['allocated'],
        'apparent_total': entry['apparent'],
        'files': entry['files'],
        'allocated_per_series': round(entry['allocated'] / series_count, 3),
        'apparent_per_series': round(entry['apparent'] / series_count, 3),
        'allocated_per_series_per_copy': round(entry['allocated'] / (2 * series_count), 3),
        'apparent_per_series_per_copy': round(entry['apparent'] / (2 * series_count), 3),
    }


def vm_category(relative):
    parts = relative.parts
    if parts[:2] == ('data', 'indexdb'):
        return 'index'
    if parts[:1] == ('data',):
        return 'data'
    if parts[:1] == ('cache',):
        return 'cache'
    return 'other'


def empty_usage():
    return {'allocated': 0, 'apparent': 0, 'files': 0}


def count_file(entry, stat):
    entry['allocated'] += stat.st_blocks * 512
    entry['apparent'] += stat.st_size
    entry['files'] += 1


def _stat_record(stat):
    return {
        'allocated': stat.st_blocks * 512,
        'apparent': stat.st_size,
        'blocks': stat.st_blocks,
        'blksize': getattr(stat, 'st_blksize', 4096),
        'ino': stat.st_ino,
    }


def _pack_relation(pack_gen, manifest_info):
    if not manifest_info.get('valid'):
        return 'manifest_invalid'
    if pack_gen is None:
        return 'unknown'
    mgen = manifest_info['generation']
    if pack_gen < mgen:
        return 'older_than_manifest'
    if pack_gen > mgen:
        return 'newer_than_manifest'
    return 'same_as_manifest'


def _build_generation_record(manifest_info, catalog_files):
    """Build per-directory manifest & pack generation accounting from one walk's lstat table."""
    manifest_stat = catalog_files.get('MANIFEST')
    manifest_tmp_files = [
        {'filename': name, **catalog_files[name]}
        for name in sorted(catalog_files)
        if name.startswith('MANIFEST') and name != 'MANIFEST'
    ]
    referenced_packs = []
    referenced_names = set()
    if manifest_info.get('valid'):
        for fname in sorted(manifest_info['packs']):
            spec_entry = manifest_info['packs'][fname]
            referenced_names.add(fname)
            fstat = catalog_files.get(fname)
            rec = {
                'filename': fname,
                'generation': spec_entry['generation'],
                'ordinal': spec_entry['ordinal'],
                'role': spec_entry['role'],
                'declared_len': spec_entry['declared_len'],
                'ref_count': spec_entry['ref_count'],
                'present': fstat is not None,
            }
            if fstat is not None:
                rec.update(fstat)
                rec['len_matches_manifest'] = fstat['apparent'] == spec_entry['declared_len']
            else:
                rec.update({'allocated': 0, 'apparent': 0, 'blocks': 0, 'blksize': 4096,
                            'ino': None, 'len_matches_manifest': False})
            referenced_packs.append(rec)

    unreferenced_packs = []
    other_catalog_files = []
    for fname in sorted(catalog_files):
        if fname.startswith('MANIFEST') or fname in referenced_names:
            continue
        fstat = catalog_files[fname]
        if fname.startswith('catalog-'):
            parsed = parse_catalog_pack_name(fname)
            p_gen, p_ord = parsed if parsed is not None else (None, None)
            unreferenced_packs.append({
                'filename': fname,
                'generation': p_gen,
                'ordinal': p_ord,
                'relation': _pack_relation(p_gen, manifest_info),
                **fstat,
            })
        else:
            other_catalog_files.append({'filename': fname, **fstat})

    def _sum_field(items, field):
        return sum(item[field] for item in items)

    ref_data = [p for p in referenced_packs if p['role'] == 'data_pack']
    ref_meta = [p for p in referenced_packs if p['role'] == 'metadata_pack']
    manifest_alloc = manifest_stat['allocated'] if manifest_stat else 0
    manifest_app = manifest_stat['apparent'] if manifest_stat else 0
    tmp_alloc = _sum_field(manifest_tmp_files, 'allocated')
    tmp_app = _sum_field(manifest_tmp_files, 'apparent')
    ref_alloc = _sum_field(referenced_packs, 'allocated')
    ref_app = _sum_field(referenced_packs, 'apparent')
    unref_alloc = _sum_field(unreferenced_packs, 'allocated')
    unref_app = _sum_field(unreferenced_packs, 'apparent')
    other_alloc = _sum_field(other_catalog_files, 'allocated')
    other_app = _sum_field(other_catalog_files, 'apparent')

    manifest_summary = {
        'exists': manifest_info.get('exists', False),
        'valid': manifest_info.get('valid', False),
        'error': manifest_info.get('error'),
        'magic': manifest_info.get('magic'),
        'generation': manifest_info.get('generation'),
        'node_lsn': manifest_info.get('node_lsn'),
        'tablet_count': manifest_info.get('tablet_count'),
        'pack_count': manifest_info.get('pack_count'),
        'metadata_pack': manifest_info.get('metadata_pack'),
        'stat': manifest_stat,
    }
    totals = {
        'manifest_allocated': manifest_alloc,
        'manifest_apparent': manifest_app,
        'manifest_tmp_allocated': tmp_alloc,
        'manifest_tmp_apparent': tmp_app,
        'referenced_allocated': ref_alloc,
        'referenced_apparent': ref_app,
        'referenced_data_allocated': _sum_field(ref_data, 'allocated'),
        'referenced_data_apparent': _sum_field(ref_data, 'apparent'),
        'referenced_meta_allocated': _sum_field(ref_meta, 'allocated'),
        'referenced_meta_apparent': _sum_field(ref_meta, 'apparent'),
        'unreferenced_allocated': unref_alloc,
        'unreferenced_apparent': unref_app,
        'other_catalog_allocated': other_alloc,
        'other_catalog_apparent': other_app,
        'catalog_allocated': manifest_alloc + tmp_alloc + ref_alloc + unref_alloc + other_alloc,
        'catalog_apparent': manifest_app + tmp_app + ref_app + unref_app + other_app,
        'catalog_files': (
            (1 if manifest_stat else 0)
            + len(manifest_tmp_files)
            + sum(1 for p in referenced_packs if p['present'])
            + len(unreferenced_packs)
            + len(other_catalog_files)
        ),
    }
    return {
        'manifest': manifest_summary,
        'referenced_packs': referenced_packs,
        'unreferenced_packs': unreferenced_packs,
        'manifest_tmp_files': manifest_tmp_files,
        'other_catalog_files': other_catalog_files,
        'totals': totals,
    }


def usage(roots, categorize, *, catalog_parts=None, catalog_generations=None):
    """Count files by category and optionally split Hourwing's catalog in the same walk."""
    found = defaultdict(empty_usage)
    for root_idx, root in enumerate(roots):
        root_path = Path(root)
        for directory, _, files in os.walk(root):
            dir_path = Path(directory)
            manifest_info = None
            meta_name = None
            if catalog_generations is not None:
                manifest_info = parse_hwtbman2_manifest(dir_path / 'MANIFEST')
                meta_name = (
                    manifest_info['metadata_pack']
                    if manifest_info.get('valid')
                    else metadata_pack_name(dir_path / 'MANIFEST')
                )
            elif catalog_parts is not None:
                meta_name = metadata_pack_name(dir_path / 'MANIFEST')
            dir_catalog_files = {} if catalog_generations is not None else None
            for name in files:
                path = dir_path / name
                try:
                    stat = path.lstat()
                except FileNotFoundError:
                    continue
                category = categorize(path.relative_to(root), name)
                count_file(found[category], stat)
                if catalog_parts is not None and category == 'catalog':
                    if name.startswith('MANIFEST'):
                        bucket = 'manifest'
                    elif name == meta_name:
                        bucket = 'metadata_pack'
                    else:
                        bucket = 'data_packs'
                    count_file(catalog_parts[bucket], stat)
                if dir_catalog_files is not None and category == 'catalog':
                    dir_catalog_files[name] = _stat_record(stat)
            if (catalog_generations is not None
                    and (dir_catalog_files or (manifest_info and manifest_info.get('exists')))):
                rel_dir = dir_path.relative_to(root_path).as_posix()
                base_label = root_path.name or f'root-{root_idx + 1}'
                dir_key = base_label if rel_dir == '.' else f'{base_label}/{rel_dir}'
                if dir_key in catalog_generations:
                    dir_key = f'{root_idx + 1}:{dir_key}'
                catalog_generations[dir_key] = _build_generation_record(
                    manifest_info, dir_catalog_files
                )
    total = {key: sum(entry[key] for entry in found.values())
             for key in ('allocated', 'apparent', 'files')}
    return {'total': total, 'categories': dict(sorted(found.items()))}


def hourwing_usage(roots):
    """Share each file's lstat across totals, breakdown, and per-generation manifest accounting."""
    parts = {key: empty_usage() for key in ('manifest', 'metadata_pack', 'data_packs')}
    generations = {}
    measured = usage(
        roots,
        lambda rel, name: hourwing_category(name),
        catalog_parts=parts,
        catalog_generations=generations,
    )
    return {
        'hourwing': measured,
        'hourwing_catalog_breakdown': parts,
        'hourwing_catalog_generations': dict(sorted(generations.items())),
    }


def per_sample(measured, samples):
    """Allocated bytes per sample in total, per copy and per category."""
    if not samples:
        return None
    total = measured['total']['allocated'] / samples
    return {'total': round(total, 4), 'per_copy': round(total / 2, 4),
            'categories': {name: round(entry['allocated'] / samples, 4)
                           for name, entry in measured['categories'].items()}}


def scrape_config(interval, jobs):
    lines = ['global:', f'  scrape_interval: {interval}', 'scrape_configs:']
    for job, targets in jobs.items():
        if targets:
            lines += [f'  - job_name: {job}', '    static_configs:',
                      '      - targets: [' + ', '.join(f"'{t}'" for t in targets) + ']']
    return '\n'.join(lines) + '\n'


def instant(port, path, query, at):
    """The single value of an instant query, or None when the result is empty."""
    code, body = ql.get(port, f'{path}?' + urlencode({'query': query, 'time': f'{at:.3f}'}),
                        timeout=600)
    if code != 200:
        raise RuntimeError(f'query {query!r} returned {code}: {body[:200]!r}')
    result = json.loads(body)['data']['result']
    return float(result[0]['value'][1]) if result else None


def windows(start, end, width):
    """Ends of consecutive `width`-second windows that cover (start, end] and end at `end`."""
    count = max(1, math.ceil((end - start) / width))
    return [end - k * width for k in range(count)][::-1]


def windowed_count(port, path, selector, start, end, width):
    return sum(instant(port, path, f'sum(count_over_time({selector}[{int(width)}s]))', at) or 0
               for at in windows(start, end, width))


def series(port, path, selector, start, end):
    """The label sets of every series with samples in [start, end]."""
    query = urlencode({'match[]': selector, 'start': f'{start:.3f}', 'end': f'{end:.3f}'})
    code, body = ql.get(port, f'{path}?{query}', timeout=600)
    if code != 200:
        raise RuntimeError(f'series {selector!r} returned {code}: {body[:200]!r}')
    return {tuple(sorted(labels.items())) for labels in json.loads(body)['data']}


def metric_sum(port, prefix, path='/metrics'):
    code, body = ql.get(port, path, timeout=10)
    if code != 200:
        raise RuntimeError(f'{path} on {port} returned {code}')
    total = 0.0
    for line in body.decode().splitlines():
        if line.startswith(prefix) and not line.startswith('#'):
            total += float(line.rpartition(' ')[2])
    return total


class Processes:
    def __init__(self, logs):
        self.logs, self.procs = logs, {}

    def start(self, name, cmd):
        with open(self.logs / f'{name}.log', 'ab') as log:
            self.procs[name] = subprocess.Popen([str(c) for c in cmd], stdin=subprocess.DEVNULL,
                                                stdout=log, stderr=log)

    def stop(self, name, timeout=60):
        proc = self.procs.pop(name)
        proc.send_signal(signal.SIGTERM)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            return proc.wait()

    def stop_all(self):
        return {name: self.stop(name) for name in list(self.procs)}


def wait_http(port, path, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if ql.get(port, path, timeout=2)[0] == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f'127.0.0.1:{port}{path} did not answer')


def version(binary, flag='-version'):
    out = subprocess.run([str(binary), flag], capture_output=True, text=True, timeout=10)
    return (out.stdout or out.stderr).strip().splitlines()[0]


def post_rw(port, path, body, timeout=60):
    code, reply = ql.post(port, path, body, timeout=timeout)
    if code not in (200, 204):
        raise RuntimeError(f'POST 127.0.0.1:{port}{path} returned {code}: {reply[:200]!r}')


def post_internal(port, path, timeout=120):
    """Send an empty POST to a VictoriaMetrics /internal/* endpoint and require 200/204."""
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        conn.request('POST', path, body=b'')
        reply = conn.getresponse()
        body = reply.read()
        if reply.status not in (200, 204):
            raise RuntimeError(f'POST 127.0.0.1:{port}{path} returned {reply.status}: {body[:200]!r}')
        return reply.status, body
    finally:
        conn.close()


def wait_vm_quiet(storage, quiet_s, timeout_s, *, metric_fn=metric_sum, sleep_fn=time.sleep,
                  monotonic_fn=time.monotonic):
    """Wait until every vmstorage reports 0 active merges for quiet_s seconds, bounded by timeout_s."""
    deadline = monotonic_fn() + timeout_s
    quiet_since = monotonic_fn()
    while True:
        active = sum(metric_fn(node['http'], 'vm_active_merges') for node in storage)
        now = monotonic_fn()
        if active > 0:
            quiet_since = now
        elif now - quiet_since >= quiet_s:
            return {'quiet_s': quiet_s, 'active_merges': active}
        if now >= deadline:
            raise RuntimeError(
                f'vmstorage merges did not settle within {timeout_s}s (active_merges={active})'
            )
        sleep_fn(min(2.0, max(0.0, deadline - now)))


def retry_ledger_metrics(ports):
    """Aggregate Hourwing retry-ledger entries and charged bytes across storage nodes."""
    entries = sum(metric_sum(port, 'hourwing_storage_retry_ledger_entries') for port in ports)
    charge = sum(metric_sum(port, 'hourwing_storage_retry_ledger_charge_bytes') for port in ports)
    return {'entries': int(round(entries)), 'charge_bytes': int(round(charge))}


def fixed_endpoint_deadline(wall_start, scrapes, pace_seconds):
    """Return the monotonic wall-clock end of the final scrape period for paced fixed-series runs."""
    if pace_seconds <= 0 or scrapes <= 0:
        return None
    return wall_start + scrapes * pace_seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('hourwing', type=Path)
    parser.add_argument('vm_bin', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--node-exporter', type=Path)
    parser.add_argument('--target', action='append', default=[],
                        help='another HOST:PORT to scrape (repeatable)')
    parser.add_argument('--duration', type=float, default=4 * 3600.0)
    parser.add_argument('--interval', default='15s')
    parser.add_argument('--count-window', type=float, default=900.0)
    parser.add_argument('--settle-timeout', type=float, default=1200.0)
    parser.add_argument('--memory-mib', type=int, default=1024)
    parser.add_argument('--fixed-series', type=int, default=0,
                        help='if > 0, drive N deterministic fixed series directly without vmagent')
    parser.add_argument('--scrapes', type=int, default=960,
                        help='number of scrapes in --fixed-series mode (default 960 = 4h at 15s)')
    parser.add_argument('--step-seconds', type=int, default=15,
                        help='logical timestamp step in seconds for --fixed-series mode')
    parser.add_argument('--batch-series', type=int, default=2000,
                        help='series per Remote Write request in --fixed-series mode')
    parser.add_argument('--pace-seconds', type=float, default=0.0,
                        help='optional wall-clock interval per scrape in --fixed-series mode')
    parser.add_argument('--sample-every', type=int, default=60,
                        help='record disk timeline every M scrapes in --fixed-series mode')
    args = parser.parse_args()
    work = args.work.resolve()
    if work.exists() and any(work.iterdir()):
        sys.exit(f'{work} must be empty or absent')
    (work / 'logs').mkdir(parents=True)
    vm = args.vm_bin.resolve()
    needed = ('vmstorage', 'vminsert', 'vmselect') if args.fixed_series > 0 else (
        'vmstorage', 'vminsert', 'vmselect', 'vmagent')
    binaries = {name: vm / f'{name}-prod' for name in needed}
    result = {'settings': {'duration_s': args.duration, 'interval': args.interval,
                           'count_window_s': args.count_window, 'tablets': TABLETS,
                           'replication_factor': 2, 'memory_mib': args.memory_mib,
                           'fixed_series': args.fixed_series,
                           'scrapes': args.scrapes if args.fixed_series > 0 else None,
                           'step_seconds': args.step_seconds if args.fixed_series > 0 else None,
                           'batch_series': args.batch_series if args.fixed_series > 0 else None,
                           'pace_seconds': args.pace_seconds if args.fixed_series > 0 else None},
              'versions': {'hourwing': version(args.hourwing, '--version'),
                           **{name: version(path) for name, path in binaries.items()}},
              'binary_sha256': {'hourwing': capture_common.sha256_file(args.hourwing),
                                **{name: capture_common.sha256_file(path) for name, path in binaries.items()}},
              'timeline': []}
    if args.node_exporter:
        result['versions']['node_exporter'] = version(args.node_exporter, '--version')
        result['binary_sha256']['node_exporter'] = capture_common.sha256_file(args.node_exporter)
    recorder = capture_common.FirstErrorRecorder(work)

    ql.Cluster.create(work, route_key_shared_k={'large': TABLETS})
    cluster = ql.Cluster(work, args.hourwing.resolve(), 2,
                         server_args=('--memory-budget-mib', str(args.memory_mib)))
    procs = Processes(work / 'logs')
    ports = ql.free_ports(13)
    storage = [{'http': ports[3 * k], 'insert': ports[3 * k + 1], 'select': ports[3 * k + 2]}
               for k in range(3)]
    vminsert, vmselect, vmagent, node_exporter = ports[9:13]
    hourwing_dirs = [work / f'data-{node}' for node in sorted(cluster.http)]
    vm_dirs = [work / 'vm' / f'storage-{k + 1}' for k in range(3)]
    hourwing_port = cluster.http[min(cluster.http)]
    hw_api, vm_api = f'{ROUTE}/api/v1', '/select/0/prometheus/api/v1'
    hw_all, vm_all = '{__name__=~".+"}', '{__name__!=""}'
    started = None
    try:
        cluster.start(True, 'boot')
        for k, node in enumerate(storage):
            procs.start(f'vmstorage-{k + 1}', [
                binaries['vmstorage'], f'-storageDataPath={vm_dirs[k]}',
                f"-httpListenAddr=127.0.0.1:{node['http']}",
                f"-vminsertAddr=127.0.0.1:{node['insert']}",
                f"-vmselectAddr=127.0.0.1:{node['select']}", '-retentionPeriod=10y',
                '-loggerLevel=WARN'])
        inserts = ','.join(f"127.0.0.1:{node['insert']}" for node in storage)
        selects = ','.join(f"127.0.0.1:{node['select']}" for node in storage)
        procs.start('vminsert', [binaries['vminsert'], f'-httpListenAddr=127.0.0.1:{vminsert}',
                                 f'-storageNode={inserts}', '-replicationFactor=2',
                                 '-loggerLevel=WARN'])
        procs.start('vmselect', [binaries['vmselect'], f'-httpListenAddr=127.0.0.1:{vmselect}',
                                 f'-storageNode={selects}', '-replicationFactor=2',
                                 '-dedup.minScrapeInterval=1ms', '-search.latencyOffset=1ms',
                                 '-search.maxUniqueTimeseries=2000000',
                                 '-search.maxSeries=200000',
                                 f"-cacheDataPath={work / 'vm' / 'select-cache'}",
                                 '-loggerLevel=WARN'])
        for port in [node['http'] for node in storage] + [vminsert, vmselect]:
            wait_http(port, '/health')

        expected_samples = None
        if args.fixed_series > 0:
            series_list = fixed_series_labels(args.fixed_series)
            prefixes = encode_series_prefixes(series_list)
            logical_span_s = max(0, (args.scrapes - 1) * args.step_seconds)
            base_s = int(time.time()) - logical_span_s - 60
            last_s = base_s + logical_span_s
            expected_samples = args.fixed_series * args.scrapes
            milestones = {1, 4, 60, 120, 240, 480, 720, args.scrapes}
            started = time.time()
            wall_start = time.monotonic()
            hw_write_path = f'{ROUTE}/api/v1/write'
            vm_write_path = '/insert/0/prometheus/api/v1/write'
            rows_sent = 0
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                for idx in range(args.scrapes):
                    target_wall = wall_start + idx * args.pace_seconds
                    if args.pace_seconds > 0:
                        delay = target_wall - time.monotonic()
                        if delay > 0:
                            time.sleep(delay)
                    ts_s = base_s + idx * args.step_seconds
                    batches = build_scrape_batches(prefixes, ts_s, idx, args.batch_series)
                    for body in batches:
                        f_hw = pool.submit(post_rw, hourwing_port, hw_write_path, body, 120)
                        f_vm = pool.submit(post_rw, vminsert, vm_write_path, body, 120)
                        f_hw.result()
                        f_vm.result()
                    rows_sent += args.fixed_series
                    scrape_no = idx + 1
                    if (scrape_no in milestones
                            or (args.sample_every > 0 and scrape_no % args.sample_every == 0)):
                        snap = {
                            'scrape': scrape_no,
                            'logical_s': (scrape_no - 1) * args.step_seconds,
                            't_s': round(time.time() - started, 1),
                            'wall_elapsed_s': round(time.monotonic() - wall_start, 3),
                            'rows_sent': rows_sent,
                            **hourwing_usage(hourwing_dirs),
                            'hourwing_retry_ledger': retry_ledger_metrics(sorted(cluster.http.values())),
                            'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel)),
                        }
                        result['timeline'].append(snap)
                        hw_cat = snap['hourwing']['categories'].get('catalog', {}).get('allocated', 0)
                        vm_idx = snap['victoriametrics']['categories'].get('index', {}).get('allocated', 0)
                        print(json.dumps({
                            'scrape': scrape_no, 'logical_s': snap['logical_s'],
                            't_s': snap['t_s'], 'rows_sent': rows_sent,
                            'hw_total': snap['hourwing']['total']['allocated'],
                            'hw_catalog': hw_cat,
                            'hw_cat_data': snap['hourwing_catalog_breakdown']['data_packs']['allocated'],
                            'hw_cat_meta': snap['hourwing_catalog_breakdown']['metadata_pack']['allocated'],
                            'vm_total': snap['victoriametrics']['total']['allocated'],
                            'vm_index': vm_idx,
                        }), flush=True)
            # Complete the final scrape period (e.g. 960 * 15s = 14,400s full 4h wall clock)
            # and capture an endpoint snapshot before draining/settling.
            end_wall = fixed_endpoint_deadline(wall_start, args.scrapes, args.pace_seconds)
            if end_wall is not None:
                rem = end_wall - time.monotonic()
                if rem > 0:
                    time.sleep(rem)
                endpoint_snap = {
                    'scrape': args.scrapes,
                    'endpoint': True,
                    'logical_s': args.scrapes * args.step_seconds,
                    't_s': round(time.time() - started, 1),
                    'wall_elapsed_s': round(time.monotonic() - wall_start, 3),
                    'rows_sent': rows_sent,
                    **hourwing_usage(hourwing_dirs),
                    'hourwing_retry_ledger': retry_ledger_metrics(sorted(cluster.http.values())),
                    'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel)),
                }
                result['timeline'].append(endpoint_snap)
            low, high = base_s - 0.5, last_s + 0.5
            # Wait for VM storage nodes to ingest both RF=2 copies (fail-closed on timeout),
            # then flush to indexdb/data via POST with status validation.
            vm_wait_deadline = time.monotonic() + 300
            added = 0.0
            while True:
                added = sum(metric_sum(node['http'], 'vm_rows_added_to_storage_total')
                            for node in storage)
                if added >= 2 * expected_samples:
                    break
                if time.monotonic() >= vm_wait_deadline:
                    raise RuntimeError(
                        f'vmstorage received {added} rows < expected {2 * expected_samples} within 300s'
                    )
                time.sleep(1)
            for node in storage:
                post_internal(node['http'], '/internal/force_flush', timeout=120)
            time.sleep(2)
        else:
            jobs = {'hourwing': [f'127.0.0.1:{port}' for port in sorted(cluster.http.values())],
                    'victoriametrics': [f"127.0.0.1:{node['http']}" for node in storage]
                    + [f'127.0.0.1:{vminsert}', f'127.0.0.1:{vmselect}'],
                    'vmagent': [f'127.0.0.1:{vmagent}'], 'extra': args.target}
            if args.node_exporter:
                procs.start('node_exporter', [args.node_exporter,
                                              f'--web.listen-address=127.0.0.1:{node_exporter}'])
                wait_http(node_exporter, '/metrics')
                jobs['node'] = [f'127.0.0.1:{node_exporter}']
            (work / 'scrape.yml').write_text(scrape_config(args.interval, jobs))
            procs.start('vmagent', [
                binaries['vmagent'], f"-promscrape.config={work / 'scrape.yml'}",
                f'-remoteWrite.url=http://127.0.0.1:{hourwing_port}{ROUTE}/api/v1/write',
                f'-remoteWrite.url=http://127.0.0.1:{vminsert}/insert/0/prometheus/api/v1/write',
                '-remoteWrite.forcePromProto=true,false',
                f"-remoteWrite.tmpDataPath={work / 'vmagent-queue'}",
                f'-httpListenAddr=127.0.0.1:{vmagent}', '-promscrape.noStaleMarkers',
                '-loggerLevel=WARN'])
            wait_http(vmagent, '/health')
            started = time.time()
            deadline = time.monotonic() + args.duration
            while time.monotonic() < deadline:
                time.sleep(min(60.0, max(0.0, deadline - time.monotonic())))
                result['timeline'].append({
                    't_s': round(time.time() - started, 1),
                    **hourwing_usage(hourwing_dirs),
                    'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel)),
                    'rows_sent': metric_sum(vmagent, 'vmagent_remotewrite_block_size_rows_sum')})
                print(json.dumps({k: (v['total']['allocated'] if isinstance(v, dict) else v)
                                  for k, v in result['timeline'][-1].items()
                                  if k not in ('hourwing_catalog_breakdown',
                                               'hourwing_catalog_generations')}), flush=True)

            drained = time.monotonic() + 300
            while metric_sum(vmagent, 'vmagent_remotewrite_pending_data_bytes') > 0:
                if time.monotonic() > drained:
                    raise RuntimeError('vmagent did not drain its queues')
                time.sleep(2)
            result['vmagent'] = {
                'rows_sent': metric_sum(vmagent, 'vmagent_remotewrite_block_size_rows_sum'),
                'requests': metric_sum(vmagent, 'vmagent_remotewrite_requests_total'),
                'retries': metric_sum(vmagent, 'vmagent_remotewrite_retries_count_total'),
                'dropped': metric_sum(vmagent, 'vmagent_remotewrite_packets_dropped_total')}
            result['vmagent']['exit'] = procs.stop('vmagent')
            ended = time.time()
            low, high = started - 60, ended + 30
            time.sleep(35)

        deadline_counts = time.monotonic() + 600
        while True:
            hw_series = series(hourwing_port, f'{hw_api}/series', hw_all, low, high)
            vm_series = series(vmselect, f'{vm_api}/series', vm_all, low, high)
            counts = {
                'hourwing_samples': windowed_count(hourwing_port, f'{hw_api}/query', hw_all, low,
                                                   high, args.count_window),
                'vm_samples': windowed_count(vmselect, f'{vm_api}/query', vm_all, low, high,
                                             args.count_window),
                'hourwing_series': len(hw_series), 'vm_series': len(vm_series),
                'series_only_in_hourwing': len(hw_series - vm_series),
                'series_only_in_vm': len(vm_series - hw_series)}
            if expected_samples is not None:
                counts['expected_samples'] = expected_samples
                counts['expected_series'] = args.fixed_series
            counts['equal'] = (
                counts['hourwing_samples'] == counts['vm_samples']
                and hw_series == vm_series
                and (expected_samples is None
                     or (counts['hourwing_samples'] == expected_samples
                         and counts['hourwing_series'] == args.fixed_series))
            )
            if counts['equal'] or time.monotonic() > deadline_counts:
                break
            time.sleep(10)
        counts['vm_samples_whole_run'] = instant(
            vmselect, f'{vm_api}/query', f'sum(count_over_time({vm_all}[{int(high - low)}s]))',
            high)
        jobs_seen = defaultdict(int)
        for labels in vm_series:
            jobs_seen[dict(labels).get('job', '')] += 1
        counts['series_by_job'] = dict(sorted(jobs_seen.items()))
        result['counts'] = counts
        samples = counts['vm_samples_whole_run'] or counts['hourwing_samples']

        try:
            result['hourwing_settle'] = cluster.settle(quiet_s=QUIET_S,
                                                       timeout_s=args.settle_timeout)
        except RuntimeError as error:
            result['hourwing_settle'] = {'error': str(error)}
            raise
        for node in storage:
            post_internal(node['http'], '/internal/force_flush', timeout=120)
        result['vm_settle'] = wait_vm_quiet(storage, QUIET_S, args.settle_timeout)
        settled = {
            **hourwing_usage(hourwing_dirs),
            'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel))}
        for node in storage:
            post_internal(node['http'], '/internal/force_merge', timeout=3600)
        result['vm_force_merge_settle'] = wait_vm_quiet(storage, QUIET_S, args.settle_timeout)
        merged = usage(vm_dirs, lambda rel, name: vm_category(rel))
        series_count = counts['hourwing_series']
        if series_count <= 0:
            raise RuntimeError('zero series observed after run; refusing empty denominator')
        hw_cat_ps = per_series(settled['hourwing'], series_count, 'catalog')
        hw_data_only = {
            'categories': {'data_packs': settled['hourwing_catalog_breakdown']['data_packs']}
        }
        hw_cat_data_ps = per_series(hw_data_only, series_count, 'data_packs')
        vm_idx_ps = per_series(settled['victoriametrics'], series_count, 'index')
        vm_idx_merged_ps = per_series(merged, series_count, 'index')
        if not vm_idx_ps or not vm_idx_ps['allocated_total']:
            raise RuntimeError('empty VictoriaMetrics index denominator after settle')
        result['measured'] = {
            'settled': settled, 'vm_after_force_merge': merged,
            'bytes_per_sample': {
                'hourwing': per_sample(settled['hourwing'], samples),
                'victoriametrics': per_sample(settled['victoriametrics'], samples),
                'victoriametrics_after_force_merge': per_sample(merged, samples)},
            'catalog_per_series': {
                'hourwing': hw_cat_ps,
                'hourwing_data_packs_only': hw_cat_data_ps,
                'victoriametrics': vm_idx_ps,
                'victoriametrics_after_force_merge': vm_idx_merged_ps,
                'ratio_allocated_vs_vm_settled': (
                    round(hw_cat_ps['allocated_total'] / vm_idx_ps['allocated_total'], 4)
                    if hw_cat_ps and vm_idx_ps and vm_idx_ps['allocated_total'] else None),
                'ratio_apparent_vs_vm_settled': (
                    round(hw_cat_ps['apparent_total'] / vm_idx_ps['apparent_total'], 4)
                    if hw_cat_ps and vm_idx_ps and vm_idx_ps['apparent_total'] else None),
                'ratio_data_packs_allocated_vs_vm_settled': (
                    round(hw_cat_data_ps['allocated_total'] / vm_idx_ps['allocated_total'], 4)
                    if hw_cat_data_ps and vm_idx_ps and vm_idx_ps['allocated_total'] else None),
                'ratio_data_packs_apparent_vs_vm_settled': (
                    round(hw_cat_data_ps['apparent_total'] / vm_idx_ps['apparent_total'], 4)
                    if hw_cat_data_ps and vm_idx_ps and vm_idx_ps['apparent_total'] else None),
                'ratio_allocated_vs_vm_merged': (
                    round(hw_cat_ps['allocated_total'] / vm_idx_merged_ps['allocated_total'], 4)
                    if hw_cat_ps and vm_idx_merged_ps and vm_idx_merged_ps['allocated_total'] else None),
                'ratio_apparent_vs_vm_merged': (
                    round(hw_cat_ps['apparent_total'] / vm_idx_merged_ps['apparent_total'], 4)
                    if hw_cat_ps and vm_idx_merged_ps and vm_idx_merged_ps['apparent_total'] else None),
            }}
    except Exception as error:
        result['error'] = f'{type(error).__name__}: {error}'
        recorder.record('disk-bytes', error)
    finally:
        try:
            result['exits'] = procs.stop_all()
        except BaseException as error:
            result['vm_stop_error'] = f'{type(error).__name__}: {error}'
            recorder.record_cleanup_error('stop_vm', error)
        try:
            cluster.stop()
        except (OSError, RuntimeError) as error:
            result['hourwing_stop_error'] = str(error)
            recorder.record_cleanup_error('stop_hourwing', error)
    (work / 'disk-bytes.json').write_text(json.dumps(result, indent=1))
    summary = {key: result.get(key) for key in ('counts', 'error')}
    summary['bytes_per_sample'] = result.get('measured', {}).get('bytes_per_sample')
    summary['catalog_per_series'] = result.get('measured', {}).get('catalog_per_series')
    print(json.dumps(summary, indent=1))
    if result.get('error') or not result.get('counts', {}).get('equal'):
        sys.exit(1)


if __name__ == '__main__':
    main()
