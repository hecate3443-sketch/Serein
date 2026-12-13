# Phase 4E-C C1-A · 签名生命周期恢复

Serein 从独立运维介质读取权威提交点，离线将生命周期记录重放到恢复后的主库。受管恢复默认关闭。C1-A 的启动门只供无索引合成实例验收。正式启用仍需 C1-B 的索引和备份证明以及联合验收。

## Manifest v1

包是恰含 `records` 和 `signed_head` 的 JSON 对象。外置 head 文件只包含同一个 `signed_head` 对象。文件使用 UTF-8，无 BOM，无末尾换行。对象递归按键排序，以紧凑 JSON 编码，Unicode 字符保留原样。解析拒绝重复键、额外字段、缺失字段、浮点数和非有限数字。实现最多接受 4 KiB 的外置 head、4096 条记录和每条 1536 字节。整包最多约 6 MiB。消费端先用已验签的外置 head 核对包尾，再逐条解析和规范化校验。4096 条可覆盖一批离线恢复，从游标到当期 head 的缺口若超过上限，恢复会拒绝该批。

| 字段 | 规则 |
| --- | --- |
| `manifest_version` | JSON 整数 `1` |
| `ledger_id`、`epoch`、`operation_id`、`source_event_id`、`key_id` | 大小写敏感的 ASCII 标识。首字符为字母或数字，随后至多 159 个字母、数字或 `._:/@-`。`epoch` 是不透明的分期标识。 |
| `seq` | 十进制字符串，范围 `0` 至 `9223372036854775807`。仅 `0` 自身可以用零起头，记录从 `1` 起。 |
| `source` | `v4:` 后接 1 至 77 个 ASCII 字符。首位是字母或数字，其余字符可以是字母、数字或 `._:-`。 |
| `prev_hash`、`record_hash`、`request_fingerprint` | 64 个小写十六进制字符。请求指纹由权威方固定，作为不透明的 SHA-256 摘要消费。 |
| `signature` | 64 字节 Ed25519 签名，使用带规范填充的标准 Base64。配置中的公钥同样编码，解码长度为 32 字节。 |

每条记录的固定字段是 `manifest_version`、`ledger_id`、`epoch`、`seq`、`prev_hash`、`action`、`source`、`source_event_id`、`operation_id`、`request_fingerprint`、`record_hash`。`action` 是 `hide`、`supersede` 或 `privacy_delete`。`supersede` 额外要求 `replacement`，其固定字段是 `source` 和 `source_event_id`，且必须指向另一个身份。`privacy_delete` 额外要求 `tombstone_id`，使用 4E-A 的稳定编号，计算为字符串 `tombstone_` 加 SHA-256 小写十六进制。散列输入是 UTF-8 的 `serein-source-lifecycle-v1`、零字节、`tombstone`、零字节及规范 JSON 数组 `[source, source_event_id]`。恢复记录不接受正文、原始本地行号、自由文本、元数据或自带公钥。操作键在同一台账和 epoch 中由 `(source, operation_id)` 唯一确定。

记录散列输入为 ASCII `serein-lifecycle-restore-v1/record`、一个零字节、以及去掉 `record_hash` 后的规范 JSON 字节。第一条记录的 `prev_hash` 是 64 个字符 `0`。之后的记录严格连续，`prev_hash` 指向前一条完整记录的 `record_hash`。

签名 head 的固定字段是 `manifest_version`、`ledger_id`、`epoch`、`seq`、`record_hash`、`key_id`、`signature`。签名消息为 ASCII `serein-lifecycle-restore-v1/head`、一个零字节、以及去掉 `signature` 后的规范 JSON 字节。空台账使用 `seq="0"` 和 64 个字符 `0` 的散列。非空包的最后一条必须匹配外置 head。允许从游标之后开始，或带上逐条匹配本库回执的重叠前缀。空包只在游标已追平或初始化已签名的空台账时有效。

### 固定互操作向量

下面两组向量分别展示单条隐私删除和隐藏、更正、隐私删除的连续链。JSON 字符串解码后的 `canonical` 是记录散列所用的精确 UTF-8 字节，`head_payload` 是 head 签名消息的 JSON 部分。两者都按上文加各自的域分隔符和零字节。向量公开公钥和签名。

~~~json
[
  {
    "name": "single-privacy-delete",
    "public_key": "BNmZPKXmk7hAzXftjhb7+QccP2TZI48Wgvkz8C40hfk=",
    "records": [
      {
        "canonical": "{\"action\":\"privacy_delete\",\"epoch\":\"epoch-1\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"operation_id\":\"op-1\",\"prev_hash\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"request_fingerprint\":\"0742e3e88f8b31ff29279fd3e3bf0f2df59e97bd378a197fbedab8f0b2ca59eb\",\"seq\":\"1\",\"source\":\"v4:golden\",\"source_event_id\":\"original\",\"tombstone_id\":\"tombstone_3a5acd1e09ea8975bd1a2d24b11f10079546761274383c6c022e1c80e720b3d0\"}",
        "hash": "e5c5f00c6962dec14fe8f278db742876c1198c3ddc0cbc085ef97fdea3ab35db"
      }
    ],
    "head_payload": "{\"epoch\":\"epoch-1\",\"key_id\":\"golden-key\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"record_hash\":\"e5c5f00c6962dec14fe8f278db742876c1198c3ddc0cbc085ef97fdea3ab35db\",\"seq\":\"1\"}",
    "signature": "qu501w4XCau+hMeIb0zQ2aKTMCA+Y+vRMM5lbyR4AEPfMonVhLHgtOsczqjKzvJJTPvWUpqvKhpNuIYiNfxECg=="
  },
  {
    "name": "hide-supersede-privacy-delete",
    "public_key": "BNmZPKXmk7hAzXftjhb7+QccP2TZI48Wgvkz8C40hfk=",
    "records": [
      {
        "canonical": "{\"action\":\"hide\",\"epoch\":\"epoch-1\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"operation_id\":\"op-1\",\"prev_hash\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"request_fingerprint\":\"75d78543bab23702b8a48302002d61297c6053c2120f9f75883876f57650f12f\",\"seq\":\"1\",\"source\":\"v4:golden\",\"source_event_id\":\"original\"}",
        "hash": "b5eb29bd9efd9db9e179bc0f2412d13d355b5f88196f7d6409b03333b1b3a576"
      },
      {
        "canonical": "{\"action\":\"supersede\",\"epoch\":\"epoch-1\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"operation_id\":\"op-2\",\"prev_hash\":\"b5eb29bd9efd9db9e179bc0f2412d13d355b5f88196f7d6409b03333b1b3a576\",\"replacement\":{\"source\":\"v4:golden\",\"source_event_id\":\"replacement\"},\"request_fingerprint\":\"510b35086ef63326d5978d6804348f9e6211d80016b79e305987cd3b78dcadcd\",\"seq\":\"2\",\"source\":\"v4:golden\",\"source_event_id\":\"original\"}",
        "hash": "ca6a9e41cd47ce7879a5cf30896a48df2f183e326dfd7322d96d7a041887ab4b"
      },
      {
        "canonical": "{\"action\":\"privacy_delete\",\"epoch\":\"epoch-1\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"operation_id\":\"op-3\",\"prev_hash\":\"ca6a9e41cd47ce7879a5cf30896a48df2f183e326dfd7322d96d7a041887ab4b\",\"request_fingerprint\":\"9ea2dedf12ce3ec94c685fa56ad1e4c4294496bf1539b754d5c455665e999b96\",\"seq\":\"3\",\"source\":\"v4:golden\",\"source_event_id\":\"original\",\"tombstone_id\":\"tombstone_3a5acd1e09ea8975bd1a2d24b11f10079546761274383c6c022e1c80e720b3d0\"}",
        "hash": "2eaa953bd36ba2e0bf8b3eea7c738ff9a58b77d6299a67aec2dd9e54ffb538bc"
      }
    ],
    "head_payload": "{\"epoch\":\"epoch-1\",\"key_id\":\"golden-key\",\"ledger_id\":\"golden-ledger\",\"manifest_version\":1,\"record_hash\":\"2eaa953bd36ba2e0bf8b3eea7c738ff9a58b77d6299a67aec2dd9e54ffb538bc\",\"seq\":\"3\"}",
    "signature": "KiPQ4wZ8TJ0wsj+eYos2+ixeShF6mp0BW5duVSOPYz0+YshxrAudTskFB9QgN31yUG+GczmgYA9eR7PLtnwBCA=="
  }
]
~~~

## 离线操作

配置使用独立运维介质中的绝对 head 路径，以及明确的身份与公钥。示例的占位值须由运维方填写。省略 `[restore]` 时保持默认关闭。写出该配置段时必须显式填写布尔值 `enabled`，启用时校验全部必填字段。关闭时也检查已填写的字段和类型。

~~~toml
[restore]
enabled = true
lineage = "synthetic-instance-a"
ledger_id = "synthetic-ledger"
epoch = "epoch-1"
signed_head = "/mnt/independent-ops/signed-head.json"

[restore.keys]
"ops-1" = "<canonical Base64 of the 32-byte Ed25519 public key>"
~~~

签名证明来源和完整性。最新性由运维介质提供，该介质必须独立于 Serein 和 V4 的备份与恢复流程。旧的合法签名文件不能证明自己仍是最新的。Serein 在实际打开的同一文件句柄上核对文件类型、实际路径及文件身份。主库、索引、配置、日志、备份和 recall 路由文件所在的受管目录及其实际目标均在排除范围内。Windows 只接受普通本地盘路径，并用打开后的实际路径和祖先目录身份识别大小写、短名和目录联接别名。配置及其公钥、介质挂载和备份策略由运维方控制。消费端只从外置路径读取 head。

先关闭业务 HTTP、MCP 和相关后台进程，再执行离线维护。v10 的合成恢复库可以先用现有 `serein init <database>` 显式升级。v11 初始化迁移事务中加入表、视图和已存在 raw 表的触发器。后建 raw 表时由 RawEventStore 在同一建表事务安装触发器。受管启动、status、verify 和 apply 都要求 v11，启动拒绝时没有自动迁移。第一份有效的包将本库游标绑定到配置的 lineage、ledger 和 epoch。此前未发布的旧 v11 验收库在缺少新版防线时会被拒绝，返修验收可使用新建合成库或由 v10 显式升级的合成库。

~~~text
serein --config <config.toml> lifecycle-restore status
serein --config <config.toml> lifecycle-restore dry-run <bundle.json>
serein --config <config.toml> lifecycle-restore apply <bundle.json> --confirm SERVICES_STOPPED
~~~

`verify` 等同 `dry-run`，`resume` 等同 `apply`。受管 HTTP 在装配和服务周期分别持锁，进入服务周期前重新验门。受管 MCP CLI 从装配到关闭持有同一把锁，启动后台任务前再次验门。离线应用还获取现有的流水线、索引和场景任务锁，并在逐记录事务之间继续持有 SQLite 独占锁。旧版服务和绕过受管入口的进程须由运维方关闭。应用会在写入前校验完整链和签名，拒绝不匹配的游标、分叉、操作键冲突和签名 head 以外的记录。

每条记录以 `BEGIN IMMEDIATE` 独立提交。事务保存稳定身份防线、4E-A 的主库变更、无正文回执和下一游标。中途出错时从最后一次提交续跑，已确认的精确重放返回零条写入。回执只保留序号、散列、操作身份、指纹、动作、应用状态、影响计数和时间。

| 动作 | 主库效果 |
| --- | --- |
| `hide` | 原话与可追踪下游记录退出普通读取和召回。原话仍可按既有审计语义保留。 |
| `supersede` | 保存稳定身份之间的历史替代边，隔离旧身份及其可追踪下游记录。持锁后的预演会在第一笔记录提交前检查整份待处理清单。 |
| `privacy_delete` | 按稳定身份和本库对应的原话行清理活动主库及可追踪依赖，重建 raw FTS。即使原话行缺失，仍清理可按稳定来源定位的依赖并保存 tombstone。 |

已有更强状态优先。`A → B` 的历史边一经建立就保持原指向。建立时 `B` 必须已存在且活动。随后可以隐藏、删除或更正 `B`，形成 `A → B → C` 等历史链。`A` 始终退出活动读取。相同指向的重放可幂等，改绑和环路会被拒绝。循环检查只读身份，最多走 256 步。当前代码保存和校验历史边，活动读取继续由来源状态控制。

清理沿用 4E-A 的来源关系与完整引文检查。在线生命周期和离线重放在移除追溯边之前共同登记无正文的 batch 和 job 编号。job 没有镜像行时，也按 batch ID 加冒号的完整前缀识别其尝试和失败记录。引用覆盖多个来源时保存各方归属。无法可靠拆分的共享载荷阻止隐私删除，返回 `pipeline_dependencies_shared`。清理和校验成功后才提交回执与游标。

完整的 `（source, source_event_id）` 可以为缺失原话的当前动作提供归属证据。历史本地行号仅用于支持的字段和来源范围。原话仍在时，只认目标自身的本地行号。原话缺失且批次载荷有精确身份时，最多接纳一个已缺行的成员。多个缺行成员或混合归属会阻止清理。对当前目标仍缺证据的历史载荷会阻止该动作。其它历史来源的歧义仍会阻止全局启动，已成功的无关动作可返回 `startup.status=blocked` 和 `pipeline_dependencies_unproven`，直至补齐证据。诊断只使用固定原因和对象标识。

已知共享导入原件或外部原话库仍持有目标时，回滚当前记录并报告原因。脱离任何可追踪来源的旧副本、历史备份、外部导出与索引仍有各自的保留边界。

启动门在组装业务服务之前检查 v11、外置签名、lineage、台账和游标，在启动后台任务之前持锁重新检查。配置的索引、休眠索引目录、未识别的数据库同目录文件或尚未验证的派生配置会阻止业务启动。离线重放仍可更新主库，结果和 status 会报告阻塞原因。正式启用需等 C1-B 提供索引与受管备份的恢复验证。

## SQLite 离线维护状态

| 库状态 | status／verify | apply |
| --- | --- | --- |
| DELETE 且没有遗留回滚日志 | 通过 SQLite 只读事务检查 | 取得 SQLite 独占锁，重新核对文件状态，再逐条提交 |
| WAL 已正常关闭且配套文件均消失，或正在使用的空 WAL 配有干净零帧索引 | 读取独立主库映像，前后核对文件状态 | 已应用记录的重放可以返回零笔。待写入的恢复须先转换为 DELETE |
| 非空 WAL，或空 WAL 配有上一轮 checkpoint 残留的索引 | 返回 `wal_requires_delete_mode` | 在打开写连接前拒绝 |
| 配套文件单件、截断、不匹配的空索引或遗留回滚日志 | 返回阻塞原因 | 在打开写连接前拒绝 |

WAL 与 SHM 的盐值无法证明它们属于当前主库。当前版本把非空 WAL 的事务、数据库缩小、未提交尾部和 checkpoint 恢复交给 SQLite 的可信本地维护流程。请在确认主库与配套文件归属且服务已停后，由该流程转换为 DELETE，再重新验证与应用。恢复命令只检查现有文件，不执行 WAL checkpoint 或转换日志模式。

只读检查前后核对文件身份、主库头和空索引的稳定内容。SQLite 的读者标记和锁字节允许正常变化。WAL 一旦出现正文即停止使用该快照。线上连接合法选择 WAL 并干净关闭后，启动门仍可检查已合并的主库映像。

Python 的检查上限为 512 MiB WAL、262,144 帧和 4 MiB SHM。上限适用于配套文件。检查读取主库头和可接受的空索引，拒绝时只返回固定原因。

主库头无法辨别两个配套文件均被外部移除与 SQLite 正常关闭。独立签名 head 继续用于核对恢复游标。备份介质完整性和外部副本证明属于后续 C1-B 验收。

### 将 WAL 转换为 DELETE

1. 停止本实例的 Serein HTTP、MCP、后台任务和所有其他数据库使用者。保持停服，直到后面的恢复检查完成。SQLite 可以发现持锁的连接，停服仍需由运维方确认。
2. 用本机实例的配置和文件来源核对主库与同目录的 `-wal`、`-shm`。从备份取库时，按同一份备份的文件清单或取得记录核对这组文件。文件名、页大小和盐值不足以证明它们属于同一实例。只有一件配套文件或归属无法确认时，先停止维护。
3. 把以下代码保存为 `normalize-serein-journal.py`，用 Python 3.12 运行。参数必须是上一步核对的主库。已有干净的 DELETE 库可以重复运行，脚本会检查独占访问和配套文件。

~~~python
import argparse
from contextlib import closing
from pathlib import Path
import sqlite3
import stat


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def sidecar_exists(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "sidecar_invalid")
    return True


def normalize(path):
    database = path.expanduser().resolve(strict=True)
    require(database.is_file(), "database_invalid")
    sidecars = [database.with_name(database.name + suffix) for suffix in ("-wal", "-shm", "-journal")]
    wal, shm, rollback = map(sidecar_exists, sidecars)
    require(not rollback, "rollback_journal_present")
    require(wal == shm, "wal_pair_incomplete")

    uri = database.as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)) as conn:
        require(conn.execute("PRAGMA main.application_id").fetchone() == (0x53524E31,), "not_a_serein_database")
        mode = conn.execute("PRAGMA main.journal_mode").fetchone()
        if mode == ("wal",):
            checkpoint = conn.execute("PRAGMA main.wal_checkpoint(TRUNCATE)").fetchone()
            require(checkpoint is not None and len(checkpoint) == 3, "checkpoint_result_invalid")
            busy, log, checkpointed = checkpoint
            print(f"busy={busy} log={log} checkpointed={checkpointed}", flush=True)
            require(busy == 0, "checkpoint_busy")
            require((log, checkpointed) == (0, 0), "checkpoint_incomplete")
            mode = conn.execute("PRAGMA main.journal_mode=DELETE").fetchone()
        else:
            require(not (wal or shm), "unexpected_wal_sidecars")
        require(mode == ("delete",), "journal_mode_not_delete")
        conn.execute("BEGIN EXCLUSIVE")
        conn.rollback()

    require(not any(sidecar_exists(path) for path in sidecars), "sidecars_remain")
    print("journal_mode=delete")


parser = argparse.ArgumentParser(description="Normalize a stopped Serein database to DELETE journal mode")
parser.add_argument("database", type=Path)
try:
    normalize(parser.parse_args().database)
except sqlite3.Error as exc:
    raise SystemExit(getattr(exc, "sqlite_errorname", None) or "sqlite_error") from None
except (OSError, RuntimeError, ValueError):
    raise SystemExit("database_path_unavailable") from None
~~~

~~~powershell
python .\normalize-serein-journal.py "path\to\main.db"
~~~

`busy` 表示 SQLite 是否遇到阻塞，`log` 是 WAL 帧数，`checkpointed` 是已合并到主库的帧数。`busy` 非零时立即退出，即使另外两个数字相同。成功的 `TRUNCATE` 已把 WAL 截为零，三个数都应为 `0`。只有这一检查通过才尝试切换日志模式。SQLite 必须返回精确的 `delete`。关闭连接后，脚本确认三种配套文件均已消失，避免遗留文件阻止后续恢复。

任何异常均以非零状态退出，输出只包含状态和原因。失败时停止流程，保留 SQLite 留下的配套文件。禁止手工删除配套文件、补空文件或继续恢复。脚本只处理 SQLite 的日志模式，生命周期的游标、防线和回执保留原样。

脚本成功后保持停服。用同一主库的配置和已核验来源的清单，按顺序运行以下三条命令。

~~~powershell
python -m serein --config "path\to\config.toml" lifecycle-restore status
python -m serein --config "path\to\config.toml" lifecycle-restore verify "path\to\bundle.json"
python -m serein --config "path\to\config.toml" lifecycle-restore apply "path\to\bundle.json" --confirm SERVICES_STOPPED
~~~

`status` 可能显示已就绪，或因待处理记录显示 `cursor_missing`、`cursor_behind_head`。遇到其他阻塞原因时先处理。`verify` 返回 `verified` 后才运行 `apply`。应用结束后确认 `startup.status` 为 `ready` 再启动业务。这套流程只规范化 SQLite 日志，备份介质的完整性证明仍由 C1-B 提供。
