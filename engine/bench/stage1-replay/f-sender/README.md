# F 单机复验

本目录保存优化版 F 的 W/M 两批共同使用的独立 runner 原包。W 和 M 的工作负载由上一级目录提供。执行和复算使用本目录的 runner。受测 Hourwing 候选是 `5d67fbfc469aefda19fa4638761e30cb0503b920`，发送器是 `8648c0bf7197b0bc748a6fea8354b0665856c634`。两台机需使用同一份已校验的发送器 Linux x86-64 ELF。

以下命令从干净仓库根目录执行。用 `F_SENDER_ELF` 指定已取得的发送器文件。

```sh
set -e
REPLAY_KIT="$PWD/engine/bench/stage1-replay"
(cd "$REPLAY_KIT" && sha256sum -c SHA256SUMS)
(cd "$REPLAY_KIT/f-sender" && sha256sum -c SHA256SUMS)
printf '%s  %s\n' '99da87946df4e0ba5e8047ab3bd35483ddd80f0b99d8700a2e5a14713620adf4' "$F_SENDER_ELF" | sha256sum -c -
RUNNER_DIR=$(mktemp -d)
tar -xzf "$REPLAY_KIT/f-sender/stage1-guest.tar.gz" -C "$RUNNER_DIR"
for lane in w m; do
  python3 -B "$RUNNER_DIR/guest.py" plan --workload-json "$REPLAY_KIT/workload-$lane.json"
done
```

按上一级[复跑一批](../README.md#复跑一批)设置双机与专用数据盘。使用上面的 `RUNNER_DIR`，将 `LOADGEN_SHA` 设为已核对的 ELF 指纹，分别用 `lane=w` 和 `lane=m` 在独立批次执行。使用报告中的 Hourwing 与 VictoriaMetrics ELF 指纹。W 留存 C8/C64 空接收端进度和在途峰值，M 的 10 万档每库每轮在正式回放前执行 64 请求回环探针，采集独立的全量输入校验回执。

复算已有原件时，将 `W_NATIVE` 和 `M_NATIVE` 指向各自解包后的原生证据目录。

```sh
python3 -B "$RUNNER_DIR/guest.py" report --evidence "$W_NATIVE"
python3 -B "$RUNNER_DIR/guest.py" report --evidence "$M_NATIVE"
```
