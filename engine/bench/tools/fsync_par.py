# Concurrent fsync throughput probe: python3 -I bench/tools/fsync_par.py DIR (uses F_FULLFSYNC on macOS).
import os, fcntl, time, threading, sys
d = sys.argv[1]
def worker(path, n, out):
    fd = os.open(path, os.O_CREAT|os.O_WRONLY|os.O_TRUNC, 0o644)
    buf = os.urandom(64*1024)
    t = time.perf_counter()
    for i in range(n):
        os.write(fd, buf)
        if hasattr(fcntl, 'F_FULLFSYNC'):
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
        else:
            os.fdatasync(fd)
    out.append(time.perf_counter() - t)
    os.close(fd); os.unlink(path)
for threads in (1, 2, 4):
    for rep in range(3):
        out = []
        ts = [threading.Thread(target=worker, args=(f'{d}/f{k}', 100, out)) for k in range(threads)]
        t0 = time.perf_counter()
        [t.start() for t in ts]; [t.join() for t in ts]
        wall = time.perf_counter() - t0
        print(f'threads={threads} rep={rep}: {threads*100} syncs in {wall:.3f}s = {threads*100/wall:.0f} syncs/s')
