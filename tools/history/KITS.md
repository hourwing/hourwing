# 历史业务回归复验指南

query 组的 19 项已在 `bc57702` 实跑。各组最终覆盖数、运行版本与验收结论以仓内历史证据汇总为准。business 的 22 项原始动态回执对应 `01fa71c`。复核时应同时核对提交、组名和用例名。[历史证据目录](../../docs/evidence/)

## 安装与输入

从产品仓根使用完整的 `tools/history/`。各组共用一份 `candidate.py` 和 `history_runner.py`；存储组还从 `engine/fixed-tests.patch` 复用已有的两个正测。安装指纹可用以下命令核对。

```sh
shasum -a 256 -c tools/history/kits-files.sha256
```

轻检查依赖本机 Python 3.9+ 和 Git。实跑另需候选指定的已安装 Rust 工具链及离线 Cargo 缓存。`--repo . --ref bc57702` 读取本地 Git 对象；核对已装正测的源码时，可将这两个参数换成 `--source .`。Git 工作树按本机 Git 索引和标准忽略规则选取 engine 内的已跟踪文件及未忽略的新文件，读取工作文件字节与执行位。未提交修改随副本保留，已删除文件缺席。普通非 Git 源码目录直接复制其文件。两种输入都排除各层的 `target` 和 `.git`，拒绝纳入链接、FIFO 等特殊文件；源码树 SHA-256 标识实际输入。

暂存后从仓根运行标准命令 `git diff --cached --check`。本目录的 `.gitattributes` 仅对四个具名补丁关闭 `blank-at-eol`，其中 `eight/H6.patch` 还关闭 `blank-at-eof`，以保留统一差异的单空格上下文行。这些属性作用于补丁文件本身，今后编辑同名文件时也生效。对补丁新增的 Rust 行，在对应源码基线上用 `git apply --whitespace=error --check` 核验目标文件的规则。例如，在 `bc57702` 尚未装存储正测的副本根运行 `git apply --whitespace=error --check tools/history/storage/normal-tests.patch`；已安装时加 `--reverse` 检查。

## 选择复验组

| 组 | 规模 | 可观察的行为 |
|---|---:|---|
| business | 22 项 | 写入、子批处理、路由及 PromQL 运算的结果或合法请求回执 |
| query | 19 项 | 正则匹配、读视图、下推、分桶、查询窗口与边界值 |
| cluster | 16 项 | 复制提交水位、任期、已确认前缀、供体选择和授权范围裁剪 |
| engine | 26 项 | WAL 恢复、持久化、读写快照、编码及协议接纳 |
| 初批 eight | 8 项 | 指定实现变异的独立断言；另有配套正测和 rustdoc 检查 |
| progress | 1 条性质 | 490 个固定角色及水位组合，含 245 个备升主分支，配两个局部数值负控 |
| storage | 14 个历史行 | 15 个具名目标；快照行以同一处变异分别核对 PromQL 和存储读视图 |

存储组补强已有历史行，进度组按性质计数。正常 Cargo 入口、历史编号和固定输入组合应分别计数。存储正测补丁新增三个测试并补强一个已有测试；逐行的实现位置、预期断言和覆盖边界见存储组清单。[存储清单](storage/cases.json)

## 轻检查

以下代码块分别在产品仓根执行。临时目录须在 Git 工作树外。每次用 `mktemp -d` 创建新的本机目录，供各入口在其下创建自己的结果文件。

```sh
kit=tools/history
prep=$(mktemp -d "${TMPDIR:-/tmp}/hourwing-history-check.XXXXXXXX")
python3 -B "$kit/history_runner.py" check --suite business --repo . --ref bc57702
python3 -B "$kit/history_runner.py" check --suite query --repo . --ref bc57702
python3 -B "$kit/cluster/matrix.py" check --repo . --ref bc57702
python3 -B "$kit/engine/matrix.py" check --repo . --ref bc57702
python3 -B "$kit/eight/run.py" --prepare --repo . --ref bc57702 --evidence "$prep/eight"
python3 -B "$kit/progress/check_progress.py" --prepare --repo . --ref bc57702 --output "$prep/progress"
python3 -B "$kit/storage/matrix.py" check --repo . --ref bc57702 --report "$prep/storage.json"
```

`check` 和 `--prepare` 核对测试、变异位置或准备树。2026-12-03 生成的旧静态记录覆盖 `fd32152` 原档及其安装正测后的副本，范围为 business、query、cluster、engine、eight 和 progress 六组的源码准备。该记录保留当时的输入及工具指纹。[旧静态记录](kits-checks.json)

## 单槽执行与证据目录

从以下命令中选择需要复验的组，按顺序执行。记录打印出的证据目录。临时源码和编译产物在私有副本，回执保存在新目录；仓内正式证据位于 `docs/evidence/`。

```sh
kit=tools/history
evidence=$(mktemp -d "${TMPDIR:-/tmp}/hourwing-history-bc57702.XXXXXXXX")
printf '%s\n' "$evidence"
python3 -B "$kit/history_runner.py" run --suite business --repo . --ref bc57702 --out "$evidence/business"
python3 -B "$kit/history_runner.py" run --suite query --repo . --ref bc57702 --out "$evidence/query"
python3 -B "$kit/cluster/matrix.py" run --repo . --ref bc57702 --out "$evidence/cluster"
python3 -B "$kit/engine/matrix.py" run --repo . --ref bc57702 --out "$evidence/engine"
python3 -B "$kit/eight/run.py" --repo . --ref bc57702 --evidence "$evidence/eight"
python3 -B "$kit/progress/check_progress.py" --repo . --ref bc57702 --output "$evidence/progress"
python3 -B "$kit/storage/matrix.py" run --repo . --ref bc57702 --out "$evidence/storage"
```

## 判读回执

先核对输入提交或源码 SHA、运行模式和具名目标。对每个负控，原版须通过；变异版须实际运行指定测试、退出 101，失败位置与预期原因相符；恢复源码后，同一正测须再次通过。编译失败、超时、零执行、变异存活和中途停止均不能记为命中。eight 的 `complete` 需要连同 `mode=run` 判读；progress 的实跑结束状态为 `complete`，准备状态为 `prepared`。正常 Cargo 的正测回执仅证明对应输入在原实现上的行为。[正常入口与证据](../../docs/evidence/2026-12-03-m1-historical-properties.md)

负控限于本地一致性、数值或窗口偏差、合法输入被过严拒绝，以及同租户合成观察。同步或写入失败使用模拟 I/O，初批的许可、计数和时间边界使用固定输入或虚拟时间。系统级资源耗尽、真实服务和跨租户访问均在覆盖范围之外。
