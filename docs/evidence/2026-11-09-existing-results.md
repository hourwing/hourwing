# 11-09 已有证据（只读）

相对主repo：`P0=../cardinaldb-wt/phase0/bench`，`P1=../cardinaldb-wt/phase1/engine/bench`；`R0=$P0/results`，`R1=$P1/results/2026-11-07`。提交/计划≠实测。

- 10M：`$R0/20261107-204958-10m-stable-cloud/`仅`harness.log`、`preflight.json`（预检/启动/销毁失败），无`result.json`；`$R0/20261107-10m-stable-cloud/ATTEMPT.md`记中止。要求见`$R0/README.md`；三档云基线三轮/median/指标未知；`$P0/README.md:185`仅规则。
- phase0：`$R0/20261107-local-100k-local-*/result.json`为100k Docker，部分valid、注入false；`$R0/README.md`明示非基线。
- phase1：`$R1/medians-*.json`记`--runs 3`/`valid_runs:3`/三值/median/单次run JSON；`$P1/RESULTS-2026-11-07.md`明示仅G1本机自检，同机短跑/抽样混杂；无高基数查询p99，不证明达标或胜VM。
- RF/持久化：`$P0/README.md:102-112`计划VM RF=2/异步确认；`$P0/review/README.md:21`要求cdb双副本fsync；100k `result.json.vm_parity`记VM ack前不fsync。`$P1/README.md:39-40`、`$P1/RESULTS-2026-11-07.md:39-40`为单机cdb fsync对VM无屏障；重启读回≠掉电，吞吐不对等。
- G2：power-loss无执行证据。`$P1/linux-g2.sh:18-19`称LazyFS/dm-log-writes另测必需；`$P1/README.md:33-35`及`$P1/RESULTS-2026-11-07.md:5-7`列Linux/分机/1M+/复现未完成，`$R1/`无产物。
- G3：`$P0/workloads/specs/*-churn.yaml`/`$P0/workloads/README.md`仅定义负载/生成器选项；`$R1/`无churn三轮/median。`$P0/review/README.md:92-96`列高层churn及缓存态缺项；同级笔记仅派工，真实churn指标/p99未知；未查spike，本次未见有效证据。

下一步（不启动）：现有入口做1次10M stable，收齐`result.json`及伴随文件再定三轮：

```bash
python3 bench/harness/run_tier.py --mode cloud --tier 10m-stable --run 1
```

```bash
python3 bench/harness/summarize.py bench/results/<该次运行目录>
```

见`$P0/harness/run_tier.py:325`及`$P0/harness/summarize.py:4`；验收valid、无注入、RF/落盘/重启/查询字段齐。G2掉电、G3、独立复现另行验收。
