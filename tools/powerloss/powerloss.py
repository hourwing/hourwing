#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Linux power-loss drivers and portable, fail-closed comparison logic."""
import argparse
from contextlib import ExitStack
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import selectors
import shutil
import struct
import subprocess
import sys
import time

from service import Campaign, oracle

MAGIC = 0x6A736677736872
FLUSH, FUA, DISCARD, MARK, METADATA = 1, 2, 4, 8, 16


def command(argv, *, timeout=120):
    result = subprocess.run([str(x) for x in argv], text=True, capture_output=True, timeout=timeout, check=False)
    record = {'command': [str(x) for x in argv], 'status': result.returncode,
              'stdout': result.stdout, 'stderr': result.stderr}
    if result.returncode:
        raise RuntimeError(json.dumps(record))
    return record


def save(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix('.tmp')
    with partial.open('w') as f:
        json.dump(data, f, indent=2)
        f.write('\n')
        oracle.sync(f)
    os.replace(partial, path)
    oracle.sync_dir(path.parent)


@dataclass(frozen=True)
class LogEntry:
    index: int
    sector: int
    sectors: int
    flags: int
    mark: str


def parse_log(path):
    """Linux 6.8 dm-log-writes v1; stream past payloads, never load the log."""
    with open(path, 'rb') as f:
        header = f.read(28)
        if len(header) != 28:
            raise ValueError('short dm superblock')
        magic, version, count, sector_size = struct.unpack('<QQQI', header)
        if magic != MAGIC or version != 1 or sector_size != 512 or count > 100000:
            raise ValueError('unsupported/oversized dm log')
        f.seek(512)
        entries = []
        for i in range(count):
            raw = f.read(512)
            if len(raw) != 512:
                raise ValueError(f'truncated dm entry {i}')
            sector, sectors, flags, data_len = struct.unpack_from('<QQQQ', raw)
            if flags & ~(FLUSH | FUA | DISCARD | MARK | METADATA) or data_len > 480:
                raise ValueError(f'unsupported dm entry {i}')
            if sectors > 131072:
                raise ValueError('entry exceeds bounded replay allocation')
            mark = ''
            if flags & MARK:
                if sectors or not data_len:
                    raise ValueError('invalid mark')
                mark = raw[32:32 + data_len].rstrip(b'\0').decode('ascii')
            entries.append(LogEntry(i, sector, sectors, flags, mark))
            if not flags & (DISCARD | MARK):
                size = sectors * sector_size
                # Seek followed by a last-byte read detects a truncated payload.
                if size:
                    f.seek(size - 1, 1)
                    if len(f.read(1)) != 1:
                        raise ValueError(f'truncated dm payload {i}')
        return entries


def enumerate_points(entries, ledger_count, random_points=0, seed=1):
    """Inclusive entry indices, each bound to the client ledger prefix then known."""
    points, candidates = [], []
    ready, ended, ack, issued = False, False, 0, 0
    receipted = 0
    flushes = 0
    for e in entries:
        if e.mark == 'ready':
            if ready:
                raise ValueError('duplicate ready')
            ready = True
        if not ready:
            continue
        if e.mark.startswith('begin-'):
            n = int(e.mark[6:])
            if n != ack + 1 or issued != ack or receipted != ack or n > ledger_count + 1:
                raise ValueError('noncontiguous submission marks')
            issued = n
        if e.mark.startswith('reply-'):
            n = int(e.mark[6:])
            if n != ack + 1 or n != issued or n > ledger_count:
                raise ValueError('noncontiguous acknowledgement marks')
            ack = n
        elif e.mark.startswith('ack-'):
            n = int(e.mark[4:])
            if n != receipted + 1 or n != ack:
                raise ValueError('unexpected ledger sync mark')
            receipted = n
        if e.flags & (FLUSH | FUA):
            flushes += 1
        point = {'entry': e.index, 'ack_count': ack, 'issued': issued, 'flags': e.flags, 'mark': e.mark}
        if e.flags & (FLUSH | FUA) or e.mark in ('ready', 'capture-end') or e.mark.startswith(('begin-', 'reply-', 'ack-')):
            points.append(point)
        elif not e.flags & MARK:
            candidates.append(point)
        if e.mark == 'capture-end':
            ended = True
            break
    if not ready or not ended or ack != ledger_count or issued != ack + 1 or not flushes or not ledger_count:
        raise ValueError('incomplete capture / no barriers / no acknowledged batches')
    points.extend(random.Random(seed).sample(candidates, min(random_points, len(candidates))))
    return sorted(points, key=lambda p: p['entry'])


def disk_leaves(nodes):
    if not nodes:
        raise ValueError('missing block-device ancestry')
    result = set()
    for node in nodes:
        if node.get('children'):
            result.update(disk_leaves(node['children']))
        elif node.get('type') == 'disk' and node.get('maj:min'):
            result.add(node['maj:min'])
        else:
            raise ValueError('unresolved block-device ancestor')
    return result


def check_scratch_disks(scratch, ledger, system):
    if scratch & (ledger | system):
        raise ValueError('scratch shares a disk with the ledger or guest root')


class Linux:
    """Own only fresh loop files/mappings. Cleanup never guesses device identities."""
    def __init__(self, args, evidence):
        if platform.system() != 'Linux' or os.geteuid() != 0:
            raise RuntimeError('requires Linux root; use local tests on macOS')
        if not args.ledger_dir.is_dir():
            raise ValueError('--ledger-dir must be an existing separate-device mount')
        self.a, self.e = args, evidence
        self.stack = ExitStack()
        args.scratch.mkdir(mode=0o700, exist_ok=False)
        self.mounts = []
        self.e['commands'] = []
        self.e['host'] = command(['uname', '-a'])
        self.e['cgroup'] = Path('/proc/self/cgroup').read_text()
        self.e['ledger_mount'] = json.loads(command(['findmnt', '-J', '-T', args.ledger_dir])['stdout'])
        scratch_dev = os.stat(args.scratch).st_dev
        if os.stat(args.ledger_dir).st_dev == scratch_dev:
            raise ValueError('client ledger must be on a separate filesystem/device from loop backing files')
        self.e['scratch_mount'] = json.loads(command(['findmnt', '-J', '-T', args.scratch])['stdout'])
        # Distinct st_dev is necessary; also reject partitions of the same disk.
        paths = (args.scratch, args.ledger_dir, Path('/'))
        sources = []
        for path in paths:
            source = command(['findmnt', '-n', '-o', 'SOURCE', '-T', path])['stdout'].strip().split('[')[0]
            fstype = command(['findmnt', '-n', '-o', 'FSTYPE', '-T', path])['stdout'].strip()
            if not source.startswith('/dev/') or fstype not in ('ext4', 'xfs'):
                raise ValueError('cannot establish disk ancestry for ' + str(path))
            tree = json.loads(command(['lsblk', '-s', '--tree', '-J', '-o', 'NAME,MAJ:MIN,TYPE', source])['stdout'])
            sources.append(disk_leaves(tree['blockdevices']))
        scratch, ledger, system = sources
        check_scratch_disks(scratch, ledger, system)
        self.e['disk_ancestry'] = dict(zip(('scratch', 'ledger', 'root'), map(sorted, sources)))

    def run(self, argv):
        r = command(argv)
        self.e['commands'].append(r)
        return r['stdout'].strip()

    def file(self, name, size=512 * 1024 * 1024):
        path = self.a.scratch / name
        with path.open('xb') as f:
            f.truncate(size)
        return path

    def loop(self, path):
        device = self.run(['losetup', '--find', '--show', '--sector-size', '512', path])
        self.stack.callback(self.run, ['losetup', '-d', device])
        return device

    def mount(self, device, name):
        path = self.a.scratch / name
        path.mkdir()
        self.run(['mount', '-t', self.a.fs, device, path])
        self.mounts.append(path)
        self.e.setdefault('mounts', []).append(json.loads(self.run(['findmnt', '-J', '-T', path])))
        return path

    def unmount(self, path):
        self.run(['umount', path])
        self.mounts.remove(path)

    def mkfs(self, device):
        self.run(['mkfs.ext4', '-F', device] if self.a.fs == 'ext4' else ['mkfs.xfs', '-f', device])

    def close(self):
        for path in reversed(self.mounts[:]):
            self.unmount(path)
        self.stack.close()


def verify_dm_witness(path, expected, present):
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        if present:
            raise ValueError('reference replay omitted the durable witness')
    else:
        if not present or data != expected:
            raise ValueError('replay contains an unexpected witness')


def dm_driver(args, evidence, campaign):
    linux = Linux(args, evidence)
    try:
        base = linux.file('base.img')
        base_loop = linux.loop(base)
        linux.mkfs(base_loop)
        linux.run(['blockdev', '--flushbufs', base_loop])
        data = args.scratch / 'data.img'
        shutil.copyfile(base, data)
        data_loop = linux.loop(data)
        log = linux.file('writes.log', 128 * 1024 * 1024)
        log_loop = linux.loop(log)
        name = f'hourwing-powerloss-{os.getpid()}'
        sectors = linux.run(['blockdev', '--getsz', data_loop])
        linux.run(['dmsetup', 'create', name, '--table', f'0 {sectors} log-writes {data_loop} {log_loop}'])
        mapping = Path('/dev/mapper') / name
        mounted = linux.mount(mapping, 'capture')
        def mark(text):
            linux.run(['dmsetup', 'message', name, '0', 'mark', text])
        # Mark before writer initialization, so namespace/segment-creation cuts
        # are covered as well as subsequent data writes.
        mark('ready')
        count = campaign.capture(mounted, args.batches, 'capture', mark)
        mark('capture-end')
        # A synced witness strictly AFTER all acceptance cuts. The reference
        # replay must contain it, and every tested prefix must omit it.
        witness = 'after-capture'
        witness_data = os.urandom(32)
        oracle.save(mounted / witness, witness_data)
        mark('witness-durable')
        linux.unmount(mounted)
        linux.run(['dmsetup', 'remove', name])
        mapping = None
        linux.run(['blockdev', '--flushbufs', log_loop])
        entries = parse_log(log)
        points = enumerate_points(entries, count, args.random_points, args.seed)
        evidence['entries'] = [asdict(e) for e in entries]
        evidence['points'] = points
        scratch = linux.file('replay.img')
        replay_loop = linux.loop(scratch)
        reference = [e for e in entries if e.mark == 'witness-durable']
        if len(reference) != 1 or reference[0].index <= points[-1]['entry']:
            raise ValueError('missing post-capture replay control')
        control = {'entry': reference[0].index, 'mark': 'witness-durable'}
        evidence['dm_witness_sha256'] = hashlib.sha256(witness_data).hexdigest()
        for point in [control, *points]:
            # Reinitialize for EVERY cut: mount recovery must never affect the next.
            linux.run(['blockdev', '--flushbufs', replay_loop])
            with base.open('rb') as source, scratch.open('r+b') as dest:
                shutil.copyfileobj(source, dest)
                dest.flush()
                os.fsync(dest.fileno())
            linux.run(['blockdev', '--flushbufs', replay_loop])
            linux.run([args.replay_log, '--log', log_loop, '--replay', replay_loop, '--limit', str(point['entry'] + 1)])
            target = None
            try:
                target = linux.mount(replay_loop, f'replay-{point["entry"]}')
                is_control = point is control
                verify_dm_witness(target / witness, witness_data, is_control)
                if is_control:
                    evidence['dm_reference'] = {'entry': point['entry'], 'witness_verified': True}
                    continue
                check = campaign.check(target, point, f"cut-{point['entry']}")
                check['future_witness_absent'] = True
            except Exception as exc:
                check = {'point': point, 'passed': False, 'recovery_error': str(exc)}
            finally:
                if target is not None:
                    linux.unmount(target)
            evidence.setdefault('checks', []).append(check)
            save(args.out, evidence)
            if not check['passed']:
                raise RuntimeError('cold recovery failed: ' + json.dumps(check))
        digest = hashlib.sha256()
        with log.open('rb') as capture:
            for chunk in iter(lambda: capture.read(65536), b''):
                digest.update(chunk)
        evidence['capture_sha256'] = digest.hexdigest()
        evidence['passed'] = True
    finally:
        # On failure remove only the mapping created by this invocation, after
        # unmounting; never remove arbitrary existing device-mapper targets.
        if 'mapping' in locals() and mapping is not None:
            for path in linux.mounts[:]:
                linux.unmount(path)
            linux.run(['dmsetup', 'remove', name])
        linux.close()


def clear_lazy(fifo, completed):
    # RDWR avoids FIFO open-order deadlock. The notification is emitted only
    # after LazyFS's clear-cache implementation has returned.
    with open(completed, 'r+b', buffering=0) as reply:
        fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        try:
            os.write(fd, b'lazyfs::clear-cache\n')
        finally:
            os.close(fd)
        with selectors.DefaultSelector() as selector:
            selector.register(reply, selectors.EVENT_READ)
            if not selector.select(20):
                raise TimeoutError('LazyFS completion timeout')
            if os.read(reply.fileno(), 4096) != b'finished::clear-cache\n':
                raise ValueError('LazyFS completion protocol')


def verify_lazy_clear(canary, backing, fifo, done):
    baseline, dirty = b'A' * 4096, b'B' * 4096
    if canary.read_bytes() != dirty or backing.read_bytes() != baseline:
        raise ValueError('canary is not dirty at the fault boundary')
    clear_lazy(fifo, done)
    if canary.read_bytes() != baseline or backing.read_bytes() != baseline:
        raise ValueError('live LazyFS did not discard the unsynced canary')


def lazy_driver(args, evidence, campaign):
    linux = Linux(args, evidence)
    daemon = output = None
    fuse_mount = None
    try:
        backing = linux.loop(linux.file('backing.img'))
        linux.mkfs(backing)
        backend = linux.mount(backing, 'backend')
        evidence['checks'] = []
        for cut in range(1, args.batches + 1):
            root = backend / f'cut-{cut}'
            root.mkdir()
            # The fixture's durable anchor, not an engine-created WAL directory.
            fd = os.open(backend, os.O_RDONLY | os.O_DIRECTORY)
            os.fsync(fd)
            os.close(fd)
            fuse_mount = args.scratch / f'fuse-{cut}'
            fuse_mount.mkdir()
            fifo = args.scratch / f'faults-{cut}.fifo'
            done = args.scratch / f'completed-{cut}.fifo'
            config = args.scratch / f'lazy-{cut}.toml'
            config.write_text(f'''[faults]\nfifo_path="{fifo}"\nfifo_path_completed="{done}"\n[cache]\napply_eviction=false\n[cache.simple]\ncustom_size="16mb"\nblocks_per_page=1\n[filesystem]\nlog_all_operations=true\nlogfile="{args.scratch}/lazy-{cut}.log"\n''')
            # LazyFS treats "-o" anywhere in the config argument as a mount option.
            # Resolve the generated name from its own directory so any scratch path works.
            lazy_argv = [str(args.lazyfs), str(fuse_mount), '--config-path', config.name, '-o', 'modules=subdir', '-o', f'subdir={root}', '-f', '-s']
            output = open(args.scratch / f'lazy-{cut}.stdout', 'w')
            daemon = subprocess.Popen(lazy_argv, cwd=config.parent, stdout=output, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 20
            while not (os.path.ismount(fuse_mount) and fifo.exists() and done.exists()):
                if daemon.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('LazyFS mount/readiness failure')
                time.sleep(.05)
            evidence.setdefault('fuse_mounts', []).append(json.loads(linux.run(['findmnt', '-J', '-T', fuse_mount])))
            canary = fuse_mount / 'unsynced-canary'
            with canary.open('wb') as f:
                f.write(b'A' * 4096)
                f.flush()
                os.fsync(f.fileno())
            with canary.open('r+b') as f:
                f.write(b'B' * 4096)
                f.flush()  # Deliberately unsynced fault-validation canary ONLY.
            capture = f'capture-{cut}'
            count = campaign.capture(fuse_mount, cut, capture)
            verify_lazy_clear(canary, root / 'unsynced-canary', fifo, done)
            # Kill daemon after cache-clear acknowledgement. Never gracefully
            # unmount before the fault or allow recovery to read FUSE kernel cache.
            daemon.kill()
            daemon.wait(timeout=15)
            daemon = None
            output.close()
            linux.run(['fusermount3', '-u', fuse_mount])
            fuse_mount = None
            if (root / 'unsynced-canary').read_bytes() != b'A' * 4096:
                raise ValueError('unsynced canary was persisted: fault ineffective')
            check = campaign.check(root, {'ack_count': count, 'issued': count + 1}, f'cold-{cut}', capture=capture)
            check['canary_unsynced_write_dropped'] = True
            check['lazyfs_command'] = lazy_argv
            check['lazyfs_cwd'] = str(config.parent)
            evidence['checks'].append(check)
            save(args.out, evidence)
            if not check['passed']:
                raise RuntimeError('cold recovery failed: ' + json.dumps(check))
        evidence['passed'] = True
    finally:
        if daemon:
            daemon.kill()
            daemon.wait(timeout=15)
        if output and not output.closed:
            output.close()
        if fuse_mount and os.path.ismount(fuse_mount):
            linux.run(['fusermount3', '-u', fuse_mount])
        linux.close()


def file_hash(path):
    digest = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description="Power-loss verification for a single Hourwing HTTP service")
    modes = parser.add_subparsers(dest='mode', required=True)
    for mode in ('smoke', 'dm', 'lazyfs'):
        p = modes.add_parser(mode)
        p.add_argument('--binary', required=True, type=Path, help="exact hourwing executable")
        p.add_argument('--ledger-dir', required=True, type=Path, help="NEW evidence directory on the client disk")
        p.add_argument('--fixture', choices=oracle.TRACE_SHA, default='churn')
        p.add_argument('--batches', type=int, choices=range(1, 36), default=2, metavar='1..35')
        if mode != 'smoke':
            p.add_argument('--scratch', required=True, type=Path, help="NEW directory on separate scratch disk")
            p.add_argument('--fs', required=True, choices=('ext4', 'xfs'))
        if mode == 'dm':
            p.add_argument('--replay-log', required=True, type=Path)
            p.add_argument('--random-points', type=int, default=8)
            p.add_argument('--seed', type=int, default=1)
        if mode == 'lazyfs':
            p.add_argument('--lazyfs', required=True, type=Path)
    args = parser.parse_args()
    if args.mode != 'smoke' and (platform.system() != 'Linux' or os.geteuid() != 0):
        parser.error('fault injection requires a disposable Linux guest with root')
    if args.mode == 'dm' and not 0 <= args.random_points <= 1000:
        parser.error('--random-points must be 0..1000')
    for name, value in vars(args).items():
        if isinstance(value, Path):
            setattr(args, name, value.resolve())
    args.ledger_dir.mkdir(mode=0o700)
    oracle.sync_dir(args.ledger_dir.parent)
    args.out = args.ledger_dir / 'result.json'
    evidence = {'passed': False, 'mechanism': args.mode, 'argv': sys.argv,
                'binary': str(args.binary), 'fixture': args.fixture, 'checks': []}
    try:
        evidence['binary_sha256'] = file_hash(args.binary)
        campaign = Campaign(args)
        if args.mode == 'smoke':
            root = args.ledger_dir / 'local-db'
            root.mkdir()
            count = campaign.capture(root, args.batches, 'capture')
            point = {'ack_count': count, 'issued': count + 1}
            check = campaign.check(root, point, 'cold')
            evidence['checks'].append(check)
            evidence['passed'] = check['passed']
        else:
            helper = args.replay_log if args.mode == 'dm' else args.lazyfs
            evidence.update(filesystem=args.fs, helper_sha256=file_hash(helper))
            driver = dm_driver if args.mode == 'dm' else lazy_driver
            driver(args, evidence, campaign)
    except Exception as exc:
        evidence.update(passed=False, error=str(exc))
        print(exc, file=sys.stderr)
    finally:
        save(args.out, evidence)
    print(json.dumps({'passed': evidence['passed'], 'mode': args.mode, 'report': str(args.out)}))
    return 0 if evidence['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
