# 历史夹具与存储验收

从产品仓根核验随仓证据，只需 Python 3.11 标准库。

~~~sh
python3.11 -B tools/history/legacy/replay.py --verify
~~~

程序重读 SHA 清单、逐一核对两个 ZIP 的成员和指纹，并将回执中的数值、断言和退出码对回索引。原表共 43 行，第 182 行分别有固定语料夹具和 JAR 字节回执。

| 定位 | 内容 |
| --- | --- |
| [cases.tsv](cases.tsv) | ledger 中 storage 与 fixtures 共用的索引。每行含源码提交、测试位置、正常与恢复值、预期失败、原回执 SHA 和随仓回执 SHA。receipt 相对于本目录。 |
| [native/results.tsv](native/results.tsv) | 14 个 Rust 用例和 4 个生命周期正例对应的同一批历史行。两列分别记录真实进程退出码和回执检查器退出码。 |
| [evidence](evidence) | 逐项 JSON 只保存一份。23 份主回执保留原字节，21 份存储回执保存可移交字段并绑定私有原件 SHA。native 与 native-replay 对应先后两次独立采集。 |
| [inputs](inputs) | 固定夹具投影 ZIP，以及历史存储归档的来源、摘要和具名通过记录。夹具成员名和 SHA 在 [pins.json](fixtures/pins.json)。 |
| [native/first-attempts.zip](native/first-attempts.zip) | 42 份首轮阶段 JSON 原字节。按用例键和阶段名定位，例如 head-postings/negative.json。对应首轮回执的 attempt_sha256 给出成员指纹。 |
| [native/build.json](native/build.json) 和 [lifecycle](lifecycle) | 原工具链与二进制指纹、合法生命周期正例及其历史出处。 |

另行复算轻量用例时，需要本地 Git 历史、显式 corpus、JAR，以及 sha256sum 或 shasum。P1_OUT 指向产品仓外尚未创建的目录。仓根以外运行时，用 --repo 指定本地工作仓或裸仓。

~~~sh
python3.11 -B tools/history/legacy/replay.py --repo . --corpus "$P1_CORPUS" --jar "$P1_JAR" --out "$P1_OUT"
~~~

该命令执行 19 项工具夹具、18 项存储轻量断言和 1 项 JAR 字节校验。其余 6 个冻结行标为 archive-only，只核对已存回执。输出的 results.tsv 将新实跑与归档行分列。冻结行的新回执和新退出码两列留空。

- 历史 corpus 的 SHA-256 为 `126c74ea6bbbbf64182c7fab4b87926f6ef67f6004e2fc8eb0b0a176d7cbdba6`。JAR 的固定值来自 `045ccb8` 的 workflow，实际字节数、单比特对照和 SHA 在 [JAR 回执](evidence/jar/ci-input-jar.json)。
- 可选的 --raw-map 接受本地 JSON，将 inputs/storage.json 中 read-snapshot 和 metadata-reopen 所用的五个归档键映射到文件。相对文件名从映射文件所在目录解析。提供 --original-receipts 时，可核对 24 份存储原回执与随仓保留字段。
- 给 --verify 附加 --native-raw 或 --lifecycle-raw 可从调用者保存的原始输出重新提取观察值。前者读取独立复采的 42 个阶段，后者读取 10 次实际调用。首轮 Rust 输出保留摘要和阶段原件。父子共同持锁保护、实际监听失败及冻结条目的覆盖范围见对应行的 boundary 和 independent_evidence。
