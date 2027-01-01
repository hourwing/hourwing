#!/usr/bin/env python3
"""Start three independent product processes on loopback."""
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import struct
import subprocess
import time
from urllib.parse import urlencode

NODES = (1, 2, 3)
WRITE_HEADERS = {'Content-Encoding': 'snappy', 'Content-Type': 'application/x-protobuf',
                 'X-Prometheus-Remote-Write-Version': '0.1.0'}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def utc_ms():
    return time.time_ns() // 1_000_000


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def save(path, data):
    with path.open('x') as stream:
        json.dump(data, stream, indent=2, allow_nan=False)
        stream.write('\n')


def event(log_file, /, **data):
    with log_file.open('a') as stream:
        stream.write(json.dumps({'at_unix_ms': utc_ms(), **data}, allow_nan=False) + '\n')


def http_request(port, method, path, payload=None, timeout=10):
    require(path.startswith('/') and not path.startswith('//'), 'requires a local HTTP path')
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        conn.request(method, path, body=payload, headers=WRITE_HEADERS if payload is not None else {})
        reply = conn.getresponse()
        return reply.status, reply.read()
    finally:
        conn.close()


def read_exact(sock, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise OSError('short TCP STATUS reply')
        buf.extend(chunk)
    return buf


def peer_status(tls, node, port, timeout=2):
    """Peer RPC STATUS over mutual TLS with the gateway identity issued by `hourwing cert`."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_verify_locations(tls / 'ca.pem')
    context.load_cert_chain(tls / 'gateway' / 'cert.pem', tls / 'gateway' / 'key.pem')
    with socket.create_connection(('127.0.0.1', port), timeout=timeout) as raw:
        with context.wrap_socket(raw, server_hostname=f'node-{node}.hourwing') as conn:
            # The preface with peer protocol versions 1..=1, then a REQUEST frame on stream 1:
            # STATUS (11), JSON null. The server answers with the version it picked.
            conn.sendall(b'HWPEER\r\n' + struct.pack('>HH', 1, 1)
                         + struct.pack('>IBIBI', 1, 1, 9, 11, 4) + b'null')
            version, _, _ = struct.unpack('>HHH', read_exact(conn, 6))
            require(version == 1, f'peer protocol version {version}')
            body, size = bytearray(), None
            while size is None or len(body) < size:
                _, kind, length = struct.unpack('>IBI', read_exact(conn, 9))
                payload = read_exact(conn, length)
                if kind == 2 and size is None:  # REPLY: body length, first bytes
                    size, = struct.unpack('>I', payload[:4])
                    require(0 < size <= 4_000_000, 'unexpected STATUS length')
                    body += payload[4:]
                elif kind == 3 and size is not None:  # DATA: more body bytes
                    body += payload
                else:
                    raise OSError(f'unexpected peer frame {kind}')
            return json.loads(body)['Ok']


def poll(label, check, seconds=45):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            result = check()
        except (OSError, http.client.HTTPException):
            result = None
        if result:
            return result
        time.sleep(0.15)
    raise RuntimeError(f'timed out waiting for {label}')


class Cluster:
    def __init__(self, root, binary, threads, slot_log):
        self.root, self.binary, self.threads, self.slot_log = root, binary, threads, slot_log
        self.children = {}
        with contextlib.ExitStack() as stack:
            sockets = [stack.enter_context(socket.socket()) for _ in range(6)]
            for sock in sockets:
                sock.bind(('127.0.0.1', 0))
            ports = [sock.getsockname()[1] for sock in sockets]
        self.http_ports = dict(zip(NODES, ports[:3]))
        self.peer_ports = dict(zip(NODES, ports[3:]))
        self.tls = root / 'tls'
        self.config = root / 'cluster.json'
        root.mkdir(mode=0o700)
        save(self.config, {'cluster': 'g7-engineering', 'tablets': 32,
                           'peers': {i: f'127.0.0.1:{p}' for i, p in self.peer_ports.items()}})
        for node in NODES:
            self.disk(node).mkdir()
        subprocess.run([binary, 'cert', '--out', str(self.tls)], check=True,
                       stdout=subprocess.DEVNULL)

    def disk(self, node):
        return self.root / f'data-{node}'

    def spawn(self, node, bootstrap):
        require(node not in self.children, 'attempt to spawn an already-owned node')
        require(not bootstrap or not any(self.disk(node).iterdir()), 'bootstrap disk is not empty')
        st = 'boot' if bootstrap else 'reopen'
        command = [self.binary, '--tablet-cluster-dir', str(self.disk(node)),
                   '--tablet-config', str(self.config),
                   '--peer-tls-dir', str(self.tls / f'node-{node}'),
                   '--tablet-node', str(node), '--listen', f'127.0.0.1:{self.http_ports[node]}',
                   '--threads', str(self.threads)]
        if bootstrap:
            command.append('--tablet-bootstrap')
        with (self.root / f'node-{node}.{st}.log').open('xb') as out:
            proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
        self.children[node] = proc
        fs = self.disk(node).stat()
        event(self.slot_log, action=st, node=node, pid=proc.pid, directory_inode=fs.st_ino,
              directory_device=fs.st_dev, command=command)

    def stop(self, node, abrupt=False):
        proc = self.children[node]
        if proc.poll() is None:
            if abrupt:
                proc.kill()
            else:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        del self.children[node]
        event(self.slot_log, action='stop', node=node, pid=proc.pid, result=proc.returncode,
              abrupt=abrupt)
        return proc.returncode

    def __enter__(self):
        try:
            for node in NODES:
                self.spawn(node, True)
            self.ready(NODES)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *exc):
        try:
            for node in tuple(self.children):
                self.stop(node)
        finally:
            if not self.children:
                shutil.rmtree(self.tls, ignore_errors=True)

    def status(self, node):
        proc = self.children[node]
        require(proc.poll() is None, f'node {node} exited with {proc.returncode}')
        info = peer_status(self.tls, node, self.peer_ports[node])
        storage = info['storage']
        require(storage['pid'] == proc.pid and storage['node'] == node, 'STATUS process binding failed')
        require(Path(storage['directory']) == self.disk(node), 'STATUS disk binding failed')
        require(os.path.samefile(f'/proc/{proc.pid}/exe', self.binary), 'executing binary differs')
        require(not storage['poisoned'] and not storage['maintenance']['failed'], 'storage unhealthy')
        return info

    def ready(self, nodes, minimum_term=1, minimum_applied=None):
        def check():
            states = {n: self.status(n) for n in nodes}
            raft = [s['raft'] for s in states.values()]
            leaders = {r['leader'] for r in raft}
            terms = {r['term'] for r in raft}
            if len(leaders) != 1 or not leaders.issubset(nodes) or len(terms) != 1:
                return None
            for r in raft:
                if r['members'] != list(NODES):
                    return None
                if r['catalog_version'] is None or r['catalog_version'] < 2 or r['term'] < minimum_term:
                    return None
                if minimum_applied is not None and (r['applied'] or {}).get('index', 0) < minimum_applied:
                    return None
            return states
        return poll(f'Raft voters {list(NODES)}, common leader and term, and static placements on nodes {list(nodes)}', check)

    def wait_empty_query(self):
        path = '/api/v1/query?' + urlencode({'query': 'sum(g7_engineering_readiness)'})

        def check():
            for node in NODES:
                code, body = http_request(self.http_ports[node], 'GET', path, timeout=3)
                if code == 503:
                    return False
                require(code == 200 and json.loads(body)['data']['result'] == [], 'readiness query disagrees')
            return True
        poll('query leases on three ordinary HTTP entries', check)
