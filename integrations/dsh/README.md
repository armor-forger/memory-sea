# apca-memory-inject

在 DSH 会话的第一步，把「记忆之海·最近活动」作为一条带来源的 user 消息追加进请求。

- 只追加，**不改系统提示**；同一会话只贴一次；`fail-open`：取数失败就不贴。
- 取数调用 `python -m engine.sea_inject`，只读库；块 ≤50 行 / ≤4 KiB。
- 不依赖 DSH 内部包，只用 `node:child_process`、`node:crypto`。

## 配置

| 字段 | 默认 | 说明 |
|---|---|---|
| `root` | 空 | 记忆库目录（含 `mcv.db`）；空则插件不启用 |
| `python` | `python` | 运行 `engine.sea_inject` 的解释器 |
| `appRoot` | 空 | 代码根（`engine/` 的父目录），用作 cwd |
| `caller` | `owner` | 授权主体 |
| `scopes` | `private` | 逗号分隔，如 `private,project` |
| `levels` | `fact` | 逗号分隔 |
| `channels` | 空 | 逗号分隔；空表示只取无群属内容 |
| `days` | `7` | 取最近几天 |
| `timeoutMs` | `2500` | 取数超时，超时即不贴 |
| `enabled` | `true` | 总开关 |

## 安装

推荐用 `plugin_manager` 安装本目录为 bundle（先替换 `cordis.patch.yml` 里的 `__APCA_*__` 占位符）：

```text
install_bundle(target = file:<本目录绝对路径>)
```

或手动在 profile 的 `cordis.patch.yml` 中插入同一条目。安装后若提示 `restart-required`，重启 DSH 生效。

## 验证

```powershell
# 1) 内容侧
python -m engine.sea_inject --root <数据目录> --days 7

# 2) 插件接线（不启动 DSH）
$env:ELECTRON_RUN_AS_NODE='1'
& $env:DSH_NODE_EXECUTABLE .\selftest.mjs
```

## 回退

从 profile 移除 `apca-memory-inject` 条目或删除 bundle；不影响记忆库与其他插件。

## 限制

- 只在 `step===1` 注入；会话中途不刷新（要刷新可把 `step` 条件放宽并加时间窗）。
- 目前内容来自 L2 切片；C4 事件卡落地后可改为“事件脸 + 状态”，会更短更像“活动摘要”。
- 同一进程内按 session 去重；进程重启后同一会话会再贴一次（可接受）。
