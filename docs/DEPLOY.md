# 部署与运维

> 本文只给通用步骤；端口、路径、账号均以 `<...>` 表示，按环境替换。

## 1. 目录

```text
<APP_DIR>/            代码（只读）
<DATA_DIR>/           数据（唯一可写）：mcv.db、归档
<BACKUP_DIR>/         备份（与数据分盘/分卷）
<TOKEN_FILE>          入库令牌（0640，服务账号可读）
```

硬约束：`<DATA_DIR>` 不要放在双向同步目录（会复制 `-wal/-shm`，等价多写者）。

## 2. 账号与权限

```bash
sudo useradd --system --shell /usr/sbin/nologin <USER>
sudo install -d -m 0750 -o <USER> -g <GROUP> <DATA_DIR>
sudo install -d -m 0700 -o <USER> -g <GROUP> <BACKUP_DIR>
sudo chown -R root:root <APP_DIR> && sudo chmod -R a-w <APP_DIR>
```

## 3. 令牌

```bash
python3 -c "import secrets; print(secrets.token_hex(32))" | sudo tee <TOKEN_FILE> >/dev/null
sudo chown root:<GROUP> <TOKEN_FILE> && sudo chmod 0640 <TOKEN_FILE>
```

令牌文件一行一枚；不入库、不进仓库、不进命令行历史。

## 4. 运行入库服务

```bash
<PYTHON> -m engine.ingest_http --root <DATA_DIR> --port <PORT> --token-file <TOKEN_FILE>
```

- 默认只绑定回环地址；远程客户端请用隧道，不要改绑公网网卡。
- 健康检查：`GET /health`（免令牌，只回 `{"ok":true}`）。
- 入库：`POST /ingest/v2/batch`；对账：`GET /ingest/v2/state`。

### systemd（示例）

```ini
[Unit]
Description=Memory Sea ingest
After=network.target

[Service]
User=<USER>
WorkingDirectory=<APP_DIR>
Environment=PYTHONUNBUFFERED=1
ExecStart=<PYTHON> -m engine.ingest_http --root <DATA_DIR> --port <PORT> --token-file <TOKEN_FILE>
Restart=on-failure
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=<DATA_DIR>

[Install]
WantedBy=multi-user.target
```

## 5. 只读 MCP

```bash
<PYTHON> -m engine.sea_mcp_server --root <DATA_DIR>
```

由客户端以 stdio 子进程拉起；环境变量绑定身份与可见范围：

```text
APCA_CALLER_ID   主体标识
APCA_SCOPES      可见域，逗号分隔
APCA_LEVELS      级别，逗号分隔
APCA_CHANNELS    频道，逗号分隔（为空则只返回无群属内容）
```

严格只读账号请使用**快照库**（见备份脚本），避免 WAL 侧文件需要目录写权限。

### HTTP MCP（跨机只读）

跨机调用时 stdio 不可用，可改用**同一个五工具门面**的 HTTP 传输（无状态 Streamable HTTP）：

```bash
<PYTHON> -m engine.sea_mcp_http --root <DATA_DIR> --port <PORT> --token-file <TOKEN_FILE>
```

- 与 stdio 版**共用同一套五工具与可见性策略**（`memory_search`、`cooccur_search`、`entity_timeline`、`shell_get`、`memory_fetch`），只是换传输层。
- 端点：`POST /mcp` 收单条 JSON-RPC 2.0 对象；`GET /health` 探活（免令牌，只回 `{"ok":true,"transport":"streamable-http","read_only":true}`）；`GET /mcp` 回 405。
- 鉴权：`Authorization: Bearer <token>`，令牌取自 `<TOKEN_FILE>`（每行一枚，同 §3）或环境变量 `APCA_HTTP_TOKEN`；缺失或错误一律回 401 + `WWW-Authenticate: Bearer`。
- **只读、无写面**：连接以 `mode=ro` + `query_only` 打开，不建表、不写库，也没有任何写接口；可直接对快照库开，无需 `<DATA_DIR>` 的目录写权限。
- 默认只绑定回环地址；绑定非回环地址时必须同时提供令牌，否则拒绝启动（退出码 2）。
- 单请求正文上限 64 KiB；v1 不实现 SSE 下行与会话（`Mcp-Session-Id`），也不做限流。

## 6. 备份与恢复

```bash
<PYTHON> deploy/backup.py --db <DATA_DIR>/mcv.db --out-dir <BACKUP_DIR> --archive-dir <DATA_DIR>/archive --keep-days 14
```

- 使用 SQLite 在线备份，能安全处理 WAL；
- 每日执行，备份与数据分盘；
- 恢复前先在隔离目录校验：`PRAGMA integrity_check`、行数、指针可达；
- 恢复后的可见范围不得宽于原库。

## 7. 自检

```bash
<PYTHON> -m engine.sea_selftest
```

覆盖：重放幂等、同键异内容拒绝、缺口拒绝、事务零残留、旧水位不续跑、混块只留文本、长块切分、重建一致性。

## 8. 会话注入（可选，DSH）

`integrations/dsh/` 是 DSH 宿主插件：在会话第一步追加“最近活动”。

1. 替换 `cordis.patch.yml` 中的 `__APCA_DATA_DIR__`、`__APCA_PYTHON__`、`__APCA_APP_ROOT__`；
2. 作为 bundle 安装，或在 profile 的 `cordis.patch.yml` 插入同一条目；
3. 若提示需要重启，重启宿主后新会话生效。

取数失败、超时或没有内容时不贴，对话照常。