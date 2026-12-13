# Phase 4E-A · V4 原话生命周期接收端

`POST /v1/host/source-lifecycle` 使用现有 Gateway Key 作为 Bearer 凭据。可写的 Serein HTTP 服务可以在合成数据验收环境的 `[runtime]` 里设置 `source_lifecycle = true`。默认值为 `false`，部署应保持默认，直到 Phase 4E-C 完成联合验收。本阶段的工作在 Serein 接收端，V4 发送端将在后续阶段接入。

## 请求与回执

请求为 UTF-8 JSON 对象，大小上限为 4096 字节。以下示例中的编号均为合成标识。

```json
{
  "version": 1,
  "operation_id": "op-demo-1",
  "action": "supersede",
  "source": "v4:demo",
  "source_event_id": "message-1",
  "raw_id": 123,
  "replacement_source_event_id": "message-2",
  "replacement_raw_id": 456
}
```

`source` 带 `v4:` 前缀，最长 80 个字符。操作 ID 和 canonical message ID 各为 1–160 个字符，以 ASCII 字母或数字开头，其余可含字母、数字或 `._:/@-`。实例标识以字母或数字开头，其余可含字母、数字或 `._:-`。本地 raw ID 是 1 至 2⁶³−1 的 JSON 整数。三元组必须指向同一条已归档原话。首次更正时，替代项须是同一 source 下另一条仍活动的原话。历史替代边保持原指向。替代项后来可隐藏、删除或更正，原身份继续退出活动读取。只有 `supersede` 带两个 replacement 字段。其它动作使用示例中的前六个字段。接口只接受列出的字段和类型，重复键、正文、自由文本原因及附加 metadata 都会被拒绝。

回执的字段固定如下。更正回执中的 `replacement` 使用和 `target` 一致的形状。隐私删除回执包含按 source 和 canonical message ID 生成的稳定 tombstone ID。

```json
{
  "status": "recorded",
  "operation_id": "op-demo-1",
  "action": "supersede",
  "target": {"source": "v4:demo", "source_event_id": "message-1", "raw_id": 123},
  "replacement": {"source": "v4:demo", "source_event_id": "message-2", "raw_id": 456},
  "affected_document_ids": [],
  "tombstone_id": null,
  "scope": "active_store",
  "receipt_digest": "<64-character lowercase SHA-256 hex>"
}
```

计算 `receipt_digest` 时先移除该字段，以递归排序键、无额外空白、保留 Unicode 的 JSON 序列化固定回执字段。散列输入依次为 UTF-8 的 `serein-source-lifecycle-v1`、一个零字节和该 JSON 的 UTF-8 字节。受影响 ID 去重并排序。幂等作用域为 `(source, operation_id)`，不同 `source` 的相同 `operation_id` 相互独立、不会冲突也不会复用对方回执。发送方须在发送前固定 `operation_id` 和请求内容。相同请求的并发提交、响应丢失后的重试和重启后的重试均读取同一份逐字节持久化的回执。

| HTTP | 情况 |
| --- | --- |
| 200 | 操作已提交或返回已落库的回执 |
| 400 / 413 | JSON 或契约无效／超过大小上限 |
| 401 | 缺少有效 Gateway Key |
| 404 | 接收端关闭或目标三元组找不到 |
| 409 | 同一 `source` 下的操作 ID 已用于不同请求，或目标及替代项不可用于该动作 |
| 503 | 存储写入、并发锁或完整清理条件不满足。整次操作可用原请求重试 |

## 动作与数据范围

| 动作 | 原话和派生记忆的结果 |
| --- | --- |
| `hide` | 原话标为 `hidden`，保留原文供明确审计。普通流水线、召回和续接读取会排除它及受影响记忆。 |
| `supersede` | 原话标为 `superseded`，登记替代关系。新原话继续正常处理，相关旧记忆退出普通召回。 |
| `privacy_delete` | 清除当前活动库和配置索引里的正文副本，受影响对象退出读取。原话身份、操作时间和无正文回执留下审计记录。 |
| Tombstone | 持久阻止对同一 `(source, source_event_id)` 再次归档。`/api/ingest-raw` 的单条结果为 `status: "tombstoned"`。 |

原话审计搜索包括 `lifecycle` 字段。Event／Scene 普通编辑、归档、软删除、替代和恢复沿用原接口。原话生命周期由独立的表管理。依赖被清除原话的混合来源记忆会整条清除，其余 canonical raw 行仍各自保留。

### 活动副本盘点

- 主库包括 raw 行、转录、metadata、FTS、冻结批次、分线记录、待处理材料、任务输入输出、尝试记录、媒体缓存和 Event 处理凭证。
- 正文链包括当前和历次 revisions、Event 原始表及证据、Scene 证据编号、绑定及历史、替代后续、叙事材料及摘要、关系与提案。按编号清理关联的写入回执、标注、交付观察与续接快照。
- 搜索侧处理配置的词项、向量、分段、实体观察、实体词表、布局及关联的 scope、旧词项和 cue 分段缓存。带缓存的检索仍重新核对 canonical 记录。原话审计入口可以保留隐藏或更正前的原文。
- SQLite 事务一起提交活动库、现有配置索引的删除、tombstone 和回执。存储繁忙、索引无法安全参加事务、可识别的共享导入原件仍持有该原话等情况会拒绝并回滚。过程使用 SQLite 回滚日志和受影响行的安全删除，不调用模型。
- 服务作业日志仅记录操作短摘要、动作、固定结果、影响对象数量及耗时。

## 备份与启用条件

当前范围为活动 SQLite、当前配置索引，以及操作完成后从这些存储生成的 Markdown 导出和数据库快照。已经发送给宿主、客户端或模型的内容有独立的存储边界。休眠索引和其他外部工件也由各自的保留流程管理。

操作之前制作的备份可能仍含有原话或派生正文。当前没有跨备份的删除保证。Phase 4E-C 将通过外部删除清单和恢复前重放处理旧备份防复活，并进行联合验收。验收通过前，真实生命周期传播保持关闭。
