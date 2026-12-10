#!/usr/bin/env python3
"""Seal the two completed P1 v2 measurements, or independently verify their portable evidence."""
import argparse
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

import run_g6_shards as shards


PINS = Path(__file__).with_name("g6_scale_seal_pins.json")
LABELS = {"short": "短段", "long": "长段"}
READBACKS = {"binary_sha256_before", "binary_sha256_after"}
REPORT = "REPORT.md"
SUMS = "SHA256SUMS"
OPERATIONS = {
    "write": "写入", "retry_write": "重试写入", "strong_read": "强一致读", "compact": "压缩整理",
    "promote": "租户提升至专属组", "migrate": "迁移 tablet", "crash_failover": "宕机接管",
    "crash_with_voter": "隔离节点后宕机接管", "reboot_backfill": "重启并回填", "reboot": "重启",
    "backfill": "回填", "reclaim_donors": "回收捐献源", "isolate_leader": "隔离 Leader",
    "isolate_follower": "隔离 Follower", "cut_leader_link": "切断 Leader 链路",
    "heal": "恢复网络连通", "stale_router_write": "旧路由写入",
}
INVALID = (shards.Invalid, shards.FirstRed, OSError, ValueError, KeyError, TypeError, IndexError, AttributeError)


@dataclass
class Stage:
    plan: dict
    summary: dict
    files: dict
    count: int


def sha(data):
    return hashlib.sha256(data).hexdigest()


def map_sha(files):
    # Same portable content fingerprint used when the first two shards were independently read.
    return sha(json.dumps(files, sort_keys=True, separators=(",", ":")).encode())


def file_hashes(directory, allowed):
    names = {p.name for p in directory.iterdir()}
    shards.need(names.issubset(allowed), "目录中存在计划外文件")
    return {name: shards.digest(directory / name) for name in sorted(names)}


def inspect_stage(directory, pin):
    plan_file = directory / "plan.json"
    shards.need(shards.digest(plan_file) == pin["plan_sha256"], "plan.json 与本轮锁定摘要不同")
    plan = shards.load_plan(plan_file)
    start = plan["start"]
    stop = start + plan["seeds"]
    size = plan["shard_size"]
    starts = range(start, stop, size)
    shards.need(len(starts) == pin["shards"], "计划分片数与封存清单不同")
    pieces = [shards.paths(directory, first, shards.span(plan, first)) for first in starts]
    names = {"plan.json", "summary.json", SUMS, "first-red.json"}
    names.update(path.name for triple in pieces for path in triple)
    files = file_hashes(directory, names)
    shards.need(files["plan.json"] == pin["plan_sha256"], "校验过程中计划发生变化")

    next_seed = shards.scan(directory, plan, readonly=True)
    if next_seed != stop:
        completed = (next_seed - start) // size
        raise shards.Invalid(f"仅完成 {completed}/{len(starts)} 片，下一个种子 {next_seed}")
    shards.finish(directory, plan, readonly=True)

    legacy = {"plan.json": files["plan.json"]}
    for index, (raw, log, result) in enumerate(pieces):
        record = shards.read(result)
        present = READBACKS.intersection(record)
        if index < 2:
            shards.need(not present, f"{result.name} 的旧片格式应无前后指纹")
            for path in (raw, log, result):
                legacy[path.name] = files[path.name]
        else:
            shards.need(present == READBACKS, f"{result.name} 缺少运行前或运行后指纹")
            shards.check_binary_readbacks(record, plan["binary_sha256"])
    shards.need(map_sha(legacy) == pin["first_two_sha256"], "前两片与先前核定的七份原件不同")
    summary = shards.read(directory / "summary.json")
    shards.need(file_hashes(directory, files) == files, "校验过程中源文件发生变化")
    return Stage(plan, summary, files, len(starts))


def inspect_pair(directories):
    pins = shards.read(PINS)
    stages, errors = {}, []
    for name, label in LABELS.items():
        try:
            stages[name] = inspect_stage(directories[name], pins[name])
        except INVALID as exc:
            errors.append(f"{label}：{exc}")
    if errors:
        raise shards.Invalid("\n".join(errors))
    for key in ("commit", "binary_sha256", "profile"):
        shards.need(stages["short"].plan[key] == stages["long"].plan[key], f"两段的 {key} 不同")
    return stages


def outcome(row, key):
    value = row.get(key, 0)
    pct = row.get(key + "_pct")
    return f"{value:,}（{pct:.3f}%）" if pct is not None else f"{value:,}（—）"


def report(stages):
    plan = stages["short"].plan
    lines = [
        "# P1 G6 v2 规模矩阵封存报告", "",
        f"测量提交为 `{plan['commit']}`。两段计划登记的 release 二进制 SHA-256 为 `{plan['binary_sha256']}`。", "",
        "## 两段测量", "",
        "| 段 | 种子范围（含两端） | 片数 | 种子数 | 步/种子 | 调度步数 | 尝试样本 | 确认样本 | 不变量违例 | 夹具错误 | 单盘峰值（字节） | 单盘峰值（inode） |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for name, label in LABELS.items():
        stage = stages[name]
        s = stage.summary
        first, n, steps = s["seed_start"], s["seeds"], s["steps_per_seed"]
        lines.append(
            f"| {label} | {first:,}–{first+n-1:,} | {stage.count} | {n:,} | {steps} | {n*steps:,} "
            f"| {s['attempted_samples']:,} | {s['acked_samples']:,} | {s['invariant_violations']} | {s['harness_errors']} "
            f"| {s['max_disk_bytes']:,} | {s['max_disk_inodes']:,} |"
        )
    lines.extend(["", "样本数跨片相加。磁盘字节数和 inode 数分别取各片记录的最大值。", "",
                  "## 二进制读回", ""])
    for name, label in LABELS.items():
        stage = stages[name]
        first = stage.plan["start"]
        last = first + 2 * stage.plan["shard_size"] - 1
        lines.append(f"- {label}前 2 片（种子 {first:,}–{last:,}）保留旧格式，未记录逐片前后指纹。"
                     f"计划、原始回执、日志和结果共七份文件均匹配先前核定的摘要。"
                     f"随后 {stage.count-2} 片均记录两次二进制读回，两次 SHA-256 均等于该段计划值。")
    lines.extend(["", "## 操作结果", "",
                  "每格给出次数及其占该段该操作选中次数的比例。两段使用同一组回执键，选中次数为零时比例以「—」表示。"
                  "旧路由写入是调度步之外的额外观测。", ""])
    keys = sorted(set(stages["short"].summary["operations"]) | set(stages["long"].summary["operations"]))
    for name, label in LABELS.items():
        lines.extend([f"### {label}", "",
                      "| 操作 | 回执键 | 选中 | 生效 effective | 无动作 noop | 拒绝 rejected |",
                      "| --- | --- | ---: | ---: | ---: | ---: |"])
        for key in keys:
            row = stages[name].summary["operations"].get(key, {})
            display = key.replace("&", "&amp;").replace("<", "&lt;").replace("|", "&#124;")
            display = " ".join(display.splitlines())
            lines.append(f"| {OPERATIONS.get(key, '操作')} | {display} | {row.get('selected', 0):,} "
                         f"| {outcome(row, 'effective')} | {outcome(row, 'noop')} | {outcome(row, 'rejected')} |")
        lines.append("")
    lines.extend(["## 原件 SHA-256", "", "| 对象 | 短段 | 长段 |", "| --- | --- | --- |"])
    for key in ("plan.json", "summary.json", SUMS):
        lines.append(f"| `{key}` | `{stages['short'].files[key]}` | `{stages['long'].files[key]}` |")
    lines.append(f"| 段内全部文件（含日志） | `{map_sha(stages['short'].files)}` | `{map_sha(stages['long'].files)}` |")
    lines.extend(["", "段内摘要以相对文件名映射至各文件 SHA-256，按键排序后对紧凑 JSON 取 SHA-256。"
                  "根目录的 `SHA256SUMS` 逐文件覆盖两段原件和本报告。", ""])
    return "\n".join(lines).encode("utf-8")


def index_bytes(stages, text):
    entries = {f"{name}/{path}": digest for name, stage in stages.items() for path, digest in stage.files.items()}
    entries[REPORT] = sha(text)
    return "".join(f"{entries[name]}  {name}\n" for name in sorted(entries)).encode()


def verify(directory, expected_digest=None):
    shards.need({p.name for p in directory.iterdir()} == {*LABELS, REPORT, SUMS}, "封存根目录文件集合不符")
    inputs = {name: directory / name for name in LABELS}
    for path in inputs.values():
        shards.need(path.is_dir() and not path.is_symlink(), "封存分段须为独立目录")
    stages = inspect_pair(inputs)
    expected_report = report(stages)
    shards.need(shards.plain(directory / REPORT).read_bytes() == expected_report, "中文报告与复算结果不符")
    index = shards.plain(directory / SUMS).read_bytes()
    shards.need(index == index_bytes(stages, expected_report), "封存清单与逐文件复算结果不符")
    digest = sha(index)
    shards.need(expected_digest is None or digest == expected_digest, "与外部记录的封存 SHA-256 不符")
    for name, stage in stages.items():
        shards.need(file_hashes(inputs[name], stage.files) == stage.files, f"{LABELS[name]}复核期间发生变化")
    return digest


def seal(short, long, destination):
    shards.need(not os.path.lexists(destination), "目标已存在，请指定新的证据目录")
    target = destination.resolve()
    inputs = {"short": short.resolve(strict=True), "long": long.resolve(strict=True)}
    named = [*inputs.values(), target]
    for i, path in enumerate(named):
        for other in named[i+1:]:
            shards.need(path != other and path not in other.parents and other not in path.parents, "目录路径重叠")

    with ExitStack() as locks:
        for path in inputs.values():
            locks.enter_context(shards.locked(path, readonly=True))
        stages = inspect_pair(inputs)
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".g6-seal-", dir=target.parent) as tmp:
            bundle = Path(tmp) / "evidence"
            bundle.mkdir()
            for name, stage in stages.items():
                destination_dir = bundle / name
                destination_dir.mkdir()
                for filename in stage.files:
                    source = shards.plain(inputs[name] / filename)
                    shutil.copyfile(source, destination_dir / filename)
                shards.need(file_hashes(destination_dir, stage.files) == stage.files, f"{LABELS[name]}复制读回不符")
            text = report(stages)
            (bundle / REPORT).write_bytes(text)
            index = index_bytes(stages, text)
            (bundle / SUMS).write_bytes(index)
            digest = verify(bundle, sha(index))
            for name, directory in inputs.items():
                original = stages[name].files
                shards.need(file_hashes(directory, original) == original, f"{LABELS[name]}封存期间发生变化")

            # Reserve a new name exclusively, then publish the verified nonempty directory on the same filesystem.
            target.mkdir()
            try:
                os.replace(bundle, target)
            except BaseException:
                target.rmdir()
                raise
            return digest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    create = actions.add_parser("seal", help="核验两段原件并发布到全新目录")
    create.add_argument("--short", type=Path, required=True)
    create.add_argument("--long", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    check = actions.add_parser("verify", help="只读复核已封存的完整材料")
    check.add_argument("--evidence", type=Path, required=True)
    check.add_argument("--sha256", help="封存时另存的根 SHA256SUMS 摘要")
    opt = parser.parse_args(argv)
    try:
        if opt.action == "seal":
            digest = seal(opt.short, opt.long, opt.output)
        else:
            digest = verify(opt.evidence, opt.sha256)
    except INVALID as exc:
        print(f"未通过：{exc}", file=sys.stderr)
        return 2
    print(f"SHA256SUMS  sha256={digest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
