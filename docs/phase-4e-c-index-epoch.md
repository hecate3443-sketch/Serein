# Phase 4E-C C1-B2 · Serein 索引代次清单与纪元切换

在 C1-A 受管恢复（`[restore]`，默认关闭）的基础上，C1-B2 补齐两项离线能力：

1. **受管本地检索索引代次清单（Index Generation Manifest v1）**：为显式配置的 `storage.index` 建立与主库恢复水位 `(lineage, ledger_id, epoch, applied_seq, applied_hash)` 及文件 SHA-256 强绑定的代次清单，确保隐私删除/隐藏/更正或纪元切换后旧索引立刻失效，不再导致已删数据“诈尸”。
2. **签名纪元切换（EpochTransitionCertificate v1）**：通过离线 Ed25519 签名的切换凭证将本库游标从已追平的 `from_epoch` 终点原子切换至全新 `to_epoch` 创世位 `(seq=0, GENESIS)`，永久保留全部既有 `source_restore_guards` / `source_restore_documents` / `source_lifecycle_*` 隐私防线，并禁止回切任何历史纪元。

未纳入代次清单的其他衍生存储（如 `embedding`、`model-indexes/`、`background`、`source`、`recall.routing_file`、`recall.germany_policy_file`）及目录内未识别文件仍保持 fail-closed 拦截（`unverified_derived_storage`）。

## Schema v12（前向迁移，v1–v11 冻结）

`schema_v12.sql` 在不修改 `schema.sql`–`schema_v11.sql` 的前提下完成前向升级：

- 重建 `source_restore_receipts` 为复合主键 `PRIMARY KEY (epoch, seq)`（保留全部既有回执与全局 `UNIQUE (source, operation_id)` / `UNIQUE (record_hash)`）；
- 重建 `source_restore_guards` 外键为 `FOREIGN KEY (epoch, seq) REFERENCES source_restore_receipts(epoch, seq) DEFERRABLE INITIALLY DEFERRED`（完整保留所有已生效防线）；
- 新增 `source_restore_epoch_transitions`（记录已完成的 `from_epoch -> to_epoch` 线性链，禁止复用或回切旧纪元）；
- 新增 `source_restore_index_generations`（登记当前受管索引代次的水位、清单哈希与索引文件哈希）。

## Index Generation Manifest v1

与 `storage.index` 同目录的配套清单文件命名为 `<index文件名>.generation.json`，采用与 C1-A 一致的规范 UTF-8 JSON（无 BOM、无末尾换行、按键排序、紧凑编码、拒绝额外字段与浮点数）：

```json
{
  "applied_hash": "<64-hex>",
  "applied_seq": "<decimal-string>",
  "epoch": "<epoch>",
  "generation_id": "gen_<hex>",
  "index": {
    "filename": "<index-basename>",
    "sha256": "<64-hex>",
    "size_bytes": 12345
  },
  "kind": "serein_index_generation",
  "ledger_id": "<ledger_id>",
  "lineage": "<lineage>",
  "manifest_version": 1
}
```

启动门校验顺序：
- 主库 `source_restore_index_generations` 水位必须精确等于当前游标（否则拒绝 `index_generation_stale`）；
- `<index>.generation.json` 与索引本体必须是普通单链接文件、无 `-wal`/`-shm`/`-journal` 侧车，且双端哈希与字节大小精确匹配（否则拒绝 `index_generation_mismatch`）；
- 索引中不得包含任何已删除、`source_lifecycle_documents` 或 `source_restore_documents` 文档（否则拒绝 `index_contains_restricted_document`）。

## EpochTransitionCertificate v1

规范 UTF-8 JSON，最大 4 KiB，签名域分隔符为 ASCII `serein-lifecycle-epoch-transition-v1` 加一个零字节，后接去掉 `signature` 后的规范 JSON 字节：

| 字段 | 规则 |
| --- | --- |
| `manifest_version` | 整数 `1` |
| `kind` | 固定 `"epoch_transition"` |
| `lineage`、`ledger_id`、`from_epoch`、`to_epoch`、`key_id` | 与 C1-A 相同的 ASCII 标识规则，且 `from_epoch != to_epoch` |
| `from_final_seq`、`from_final_hash` | 旧纪元最终序号与 64 位小写 hex 散列；`0` 与 64 个 `0` 严格互为充要条件 |
| `signature` | 64 字节 Ed25519 签名的规范标准 Base64 |

### 固定互操作向量

与 C1-A 第二组向量（`epoch-1`, `seq="3"`）衔接的合成切换向量（公开测试公钥与签名，无私钥）：

```json
{
  "name": "epoch-1-to-epoch-2",
  "public_key": "tjI/PmuRSEn8q/gSoGLWSZZDVUhPpL3JI75/cXx0SOQ=",
  "canonical": "{\"from_epoch\":\"epoch-1\",\"from_final_hash\":\"2eaa953bd36ba2e0bf8b3eea7c738ff9a58b77d6299a67aec2dd9e54ffb538bc\",\"from_final_seq\":\"3\",\"key_id\":\"golden-key\",\"kind\":\"epoch_transition\",\"ledger_id\":\"golden-ledger\",\"lineage\":\"golden-lineage\",\"manifest_version\":1,\"to_epoch\":\"epoch-2\"}",
  "signature": "ngtVCHN469F+FoF7Ws5+sOQkMvegY4K2aDkR3xj1I58Foc5+eOkYhXpDofkBDXJkmYsobfTCql3hKmBxBnUOBQ==",
  "certificate_sha256": "30bb14f08ea141f9fde5ee0d329ce7921c0d29dbc651cb6829f582df522c8dd3"
}
```

## 离线维护命令

所有操作必须在停服且主库处于 `DELETE` 日志模式时执行：

```text
serein --config <config.toml> lifecycle-restore rebuild-index --confirm SERVICES_STOPPED
serein --config <config.toml> lifecycle-restore transition-epoch <cert.json> --confirm SERVICES_STOPPED
```
