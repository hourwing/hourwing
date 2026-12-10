"""Host and disk measurements for lib.sh. All public values are JSON."""
import hashlib
import json
import os
import re
import stat
import subprocess
import sys


def command(*args):
    try:
        return subprocess.check_output(args, stderr=subprocess.DEVNULL, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def positive(value):
    return int(value) if value.isdigit() and int(value) > 0 else None


def proc_text(name):
    try:
        with open("/proc/" + name, encoding="ascii", errors="replace") as f:
            return f.read()
    except OSError:
        return ""


def linux_mem_kib():
    return {k: int(v) for k, v in re.findall(r"^(\w+):\s*(\d+) kB$", proc_text("meminfo"), re.M)}


def host_info():
    u = os.uname()
    cpu = u.machine
    cores = mem = None
    os_name = u.sysname
    if u.sysname == "Darwin":
        cpu = command("sysctl", "-n", "machdep.cpu.brand_string") or cpu
        cores = positive(command("sysctl", "-n", "hw.ncpu"))
        mem = positive(command("sysctl", "-n", "hw.memsize"))
        os_name = ("macOS " + command("sw_vers", "-productVersion")).rstrip()
    elif u.sysname == "Linux":
        model = re.search(r"^(?:model name|Hardware)[ \t]*:[ \t]*(\S[^\n]*)$", proc_text("cpuinfo"), re.M)
        if model:
            cpu = model[1].strip()
        cores = os.cpu_count()
        total = linux_mem_kib().get("MemTotal")
        if total is not None:
            mem = total * 1024
        os_name = "Linux " + u.release
    # Match the historical digest of the newline-terminated output of hostname.
    digest = hashlib.sha256(os.fsencode(u.nodename) + b"\n").hexdigest()
    return dict(cpu=cpu or None, cores=cores, mem_bytes=mem, os=os_name,
                kernel=u.release, hostname_hash=digest[:12])


def host_memory():
    out = dict(swap_used_mib=None, page_size=None, free_mib=None,
               compressor_stored_mib=None, compressor_occupied_mib=None, wired_mib=None)
    if sys.platform == "darwin":
        swap = command("sysctl", "-n", "vm.swapusage")
        used = re.search(r"\bused\s*=\s*([\d.]+)M\b", swap)
        if used:
            out["swap_used_mib"] = float(used[1])
        vmstat = command("vm_stat")
        size = re.search(r"page size of (\d+) bytes", vmstat)
        out["page_size"] = int(size[1]) if size else positive(command("sysctl", "-n", "hw.pagesize"))
        for key, label in (("free_mib", "Pages free"), ("wired_mib", "Pages wired down"),
                           ("compressor_stored_mib", "Pages stored in compressor"),
                           ("compressor_occupied_mib", "Pages occupied by compressor")):
            pages = re.search(label + r":\s+(\d+)", vmstat)
            if pages and out["page_size"]:
                out[key] = round(int(pages[1]) * out["page_size"] / 1048576)
    elif sys.platform == "linux":
        out["page_size"] = positive(command("getconf", "PAGESIZE"))
        mem = linux_mem_kib()
        if "SwapTotal" in mem and "SwapFree" in mem:
            out["swap_used_mib"] = (mem["SwapTotal"] - mem["SwapFree"]) / 1024
        if "MemFree" in mem:
            out["free_mib"] = round(mem["MemFree"] / 1024)
    return out


def apparent_bytes(directory):
    """Sum regular file lengths per directory entry, without following symlinks."""
    pending = [directory]
    total = 0
    try:
        root = os.lstat(directory)
        if not stat.S_ISDIR(root.st_mode):
            return root.st_size if stat.S_ISREG(root.st_mode) else 0
        while pending:
            with os.scandir(pending.pop()) as entries:
                for entry in entries:
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(entry.path)
                    elif stat.S_ISREG(info.st_mode):
                        total += info.st_size
    except OSError as exc:
        print(exc, file=sys.stderr)
        return None
    return total


if __name__ == "__main__":
    measure = {"host": host_info, "memory": host_memory, "apparent-bytes": apparent_bytes}
    print(json.dumps(measure[sys.argv[1]](*sys.argv[2:])))
