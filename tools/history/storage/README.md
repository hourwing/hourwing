# 存储业务负控

14 个旧存储行各改动一个实现位置。每行使用同一个正常 Cargo 入口完成原版通过、指定断言失败、恢复版通过。109 行在同一次变异下分别检查 PromQL 查询和存储读视图。精确测试名、产品函数、变异前后文本、预期 panic 和已审测试函数 SHA-256 均在 `cases.json`。

## 从产品仓根使用

```sh
python3 -B tools/history/storage/matrix.py check --repo . --ref b22440b
python3 -B tools/history/storage/matrix.py check --repo . --ref bc57702
python3 -B tools/history/storage/matrix.py check --source /path/to/assembled/engine
python3 -B tools/history/storage/matrix.py run --repo . --ref bc57702
```

`check` 只做准备和源码还原，可用 `--report PATH` 保存新 JSON。未来获分配单槽后使用 `run`，用 `--row 109` 可只跑一行。每次调用只建立一个私有 engine 副本。需要 Python 3.9+、Git 和同目录树内的 `../candidate.py`、`../history_runner.py`、`../engine/fixed-tests.patch`。运行阶段还需已装好的工具链和本地依赖。

`normal-tests.patch` 面向仓根，仅包含正常正测。正式安装前可运行 `git apply --whitespace=error --check tools/history/storage/normal-tests.patch`。历史工具在私有副本中识别整份已安装补丁，对旧档还从 engine 包提取 H2、H7 各自的原正测。程序检验具名测试及辅助断言函数的 SHA、模块路径、单点变异及其逆操作。每个运行回执记录实际命令、退出码、测试集合和 panic 来源。原版按 Cargo target 合并运行；每条负控与恢复测试分别按全名运行，使用离线依赖、单编译作业和单测试线程。

红态必须在目标线程、目标文件及实际行号出现指定诊断，恰好一个测试失败并退出 101。编译失败、零执行、多个 panic、变异存活或恢复失败均不能形成完成回执。身份及协议项使用同库正常数据或合法输入过严拒绝，切块项仅改局部数值。冻结路径未加入验收。
