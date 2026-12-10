# ackcheck

这个独立客户端先同步写入准备记录，再发送 Prometheus remote write 请求，将收到的成功回执写入账本。它能在数据库重开后读取原始导出，并从已封账的客户端账本重建预期样本。生成器 v1 的指标名 `cdb_durability` 是封账样本的一部分，复验沿用该名称。Go 模块来自 `2c7a0ddc2bca6bfdaaa124ee7038a80d8a5d7458`，另外纳入 RF2 候选的首批回执检查。

在此目录使用 Go 1.22.1 及预置模块缓存构建和运行测试。

```sh
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off
go test -mod=readonly ./...
go build -mod=readonly -buildvcs=false -o "$NEW_BIN/ackcheck" .
```

向隔离的测试地址写入一批 16 个合成样本。每个阶段使用新的运行名和不存在的账本文件。

```sh
"$NEW_BIN/ackcheck" write --write-url "$TEST_WRITE_URL" --ledger "$NEW_LEDGER" \
  --run "$UNIQUE_RUN" --series 16 --batch-series 16 --steps 1 --batches 1 \
  --concurrency 1 --retries 0 --require-first-ack
"$NEW_BIN/ackcheck" verify --read-url "$DIRECT_RAW_EXPORT_URL" --reader export \
  --ledger "$NEW_LEDGER" --require-acked-samples 16
```

`--require-first-ack` 要求首批收到 HTTP 204，首批无法确认时停止扩大写入。`--require-acked-samples` 为每个封账阶段设置最少实际确认数；在故障前和接管后分别使用各自账本以及预定的 256 样本门槛。独立客户端能检验值、缺失和多余样本，并报告相同数据的重复条数。RF2 最终验收另由两侧落盘凭证证明回执归属，由独立核对器拒绝重复的原盘样本。 [三机验收](../../rf2-acceptance/README.md)
