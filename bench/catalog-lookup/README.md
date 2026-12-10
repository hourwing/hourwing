# Hourwing Hourwing 冷标签目录查找实验

写入方遇到内存里没有的标签时，须判断磁盘上是否已有这组完整标签。实际写入会把一批这样的键合并，最多顺扫一次目录。这个目录保存相同批次下的读取量与实测耗时，以及一个候选索引的离线路由推算。实验说明与 Rust example 均取自固定快照，沿用当时的引擎路径。可以直接从本地 Git 对象读取：

```sh
export GIT_ALLOW_PROTOCOL= GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1
git show 07ca12cd8fa82a5558746ecea6cc326838ed13cb:engine/bench/CATALOG-LOOKUP-COST.md
git show 07ca12cd8fa82a5558746ecea6cc326838ed13cb:engine/crates/cdb-engine/examples/catalog_lookup_cost.rs
```

这些实验均独立于生产写入路径。

## 已测到什么

在 32,768 组合成标签上，每次取 16 个全旧、全新或混合键。每种文件布局和标签组合有 18 个不同批次，三种方法各交错执行三次。每个文件恰好含一块，读取前已经预热。表中的块数是每组 18 批的合计。

| 文件数 | 16 键的构成 | 32 位跨度掩码实读块数 | 完整 64 位块图推算候选块数 | 可少读的批数 |
|---:|---|---:|---:|---:|
| 32 | 全旧 | 467 | 467 | 0/18 |
| 32 | 全新 | 360 | 360 | 0/18 |
| 32 | 混合 | 418 | 418 | 0/18 |
| 64 | 全旧 | 1,125 | 624 | 17/18 |
| 64 | 全新 | 786 | 438 | 9/18 |
| 64 | 混合 | 1,120 | 539 | 17/18 |

在 64 文件布局的 54 批中，32 位跨度掩码相对原四槽索引只改变了一批的读取量。它是全新键的第 17 批（从 0 开始编号），顺扫和四槽各读 64 块，跨度掩码读 20 块。三者同批实测中位耗时分别为 4.559、4.811、1.403 毫秒。另有 43 批回退为一次全扫。64 位块图在这 43 批上推算选中 1,322 块，原跨度掩码实际读取 2,752 块。该推算使用相同哈希桶、块布局、批次和原始 972 条记录，无数据库访问。64 位块图的真实解压、耗时、重建代价和进程内存仍待测。引擎说明中记录的计时仅覆盖该合成目录查找实验，规模吞吐与查询 p99 仍需另行验收。

## 本地复核已有结果

从仓库根目录运行。两个 Python 入口只依赖标准库。[单键 CSV](single-key.csv) 保存早期 280 条观察，[批次 CSV](batches.csv) 保存 104 条观察。[16 键测量](observations.csv) 记录三种方法的 972 条实测，SHA-256 为 `aa48670d10846bcb919633e11eea64f42ac138601107db2cd6705a8def755901`。`paired.py` 对同批的三次实测取中位数，`bitmap_projection.py` 复核原路由并生成候选块数。

```sh
python3 -I -S -B bench/catalog-lookup/paired.py
python3 -I -S -B bench/catalog-lookup/bitmap_projection.py
```

要逐批检查 108 条预期，可让 `--expected-csv` 写入一个尚不存在的文件，再用 `cmp` 与 [冻结预期](bitmap64-expected.csv) 比对。冻结预期 SHA-256 为 `438fb2b72a3516e0e58a3e0882c498c6d492b11728a934c306a98a6cf1a0f214`。

## 下一次 Linux 单作业测量

[候选补丁](bitmap64.patch) 增加 `--bitmap64` 实验参数及两项具名用例，覆盖第 63 位、候选块去重、完整标签碰撞核对和多于 64 块时的拒绝。它只改变 example。现有记录没有这份补丁的 Rust 实测或 Clippy 结果。

在已获准的 Linux 实验机准备 Rust 1.88.0 和锁定依赖缓存。本地仓库需要实验所用的根树 `07ca12cd8fa82a5558746ecea6cc326838ed13cb`。如果只克隆了 main 且没有该树，先从归档取得保留该树的快照。设置 `NEW_RESULT_DIR` 为尚不存在且可写的目录，从仓库根目录运行以下命令。

```sh
bash bench/catalog-lookup/run-bitmap-linux.sh . "$NEW_RESULT_DIR"
```

脚本从固定根树导出临时源码，再应用补丁、执行边界用例、采集实际块数及耗时并运行针对该 example 的 Clippy。`source-tree.out` 记录实际校验的树，`source.out` 保留原实验提交标识 `572ecb027fe9ca89ab51585a656641a3da67b6fe`。结果目录保存命令、退出码和采样输出。正式比较应在相同批次上核对 972 条实读记录与 16 条重建记录，进程 RSS 另测。
