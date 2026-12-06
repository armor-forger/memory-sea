# apca-memory-inject

**一个 DSH 插件**，只配 **一个地址 + 一个令牌**：

- **注入**：会话第一步把「记忆之海·最近活动」作为一条带来源的 user 消息追加进请求（**按节律**，见下）；
- **捕获**：回合收尾后**静默**把新会话增量写回记忆中心（插件内置 `sync.cjs`，不需要外部计划任务，也不需要配置脚本路径）；
- **查询**：`memory_brief_status` DSH 工具（优先）或 `status.cjs` CLI（兜底）查看注入节律状态，只读、不含记忆内容。

安装后在 profile 里填 `serverUrl` + `token` 即可，其余全部由插件内部推导：

- `briefUrl = 去尾斜杠(serverUrl) + '/brief'`（允许 baseUrl 带路径前缀）；
- 同步脚本 = 插件目录里的 `sync.cjs`；node = `process.execPath`（spawn 时自动带 `ELECTRON_RUN_AS_NODE=1`）；
- 令牌文件、状态文件、播种文件、DSH 会话目录都由 `sync.cjs` 按固定规则推导（见下）。

注入只追加、**不改系统提示**；`fail-open`：取数失败/配置非法就不贴，绝不阻塞对话。捕获不弹窗、不阻塞、失败静默。

## 配置（对外 13 项）

### 基础（8 项）

| # | 字段 | 默认 | 说明 |
|---|---|---|---|
| 1 | `serverUrl` | 空 | **必填**。记忆中心只读面 baseUrl，如 `http://127.0.0.1:8081`（可带路径前缀；**不要带 `/brief`**、不要带 query/fragment）。非法 → 注入 fail-open |
| 2 | `token` | 空 | **必填**（服务端要求时）。与 MCP 同一枚 Bearer 令牌；空则请求不带 `Authorization`（服务端 401 → fail-open） |
| 3 | `scopes` | `private` | 授权范围声明（兼容保留；`/brief` 实际按服务端环境策略 `APCA_SCOPES` 决定） |
| 4 | `enabled` | `true` | 插件总开关（注入 + 捕获） |
| 5 | `captureEnabled` | `true` | 捕获开关；`false` 时不同步、不注册捕获监听 |
| 6 | `injectEnabled` | `true` | 注入开关；`false` 时只捕获、不贴块（pre-step 仍作捕获兜底） |
| 7 | `syncMinIntervalMs` | `30000` | 捕获节流窗口（毫秒）：窗口内最多触发一次 |
| 8 | `days` | `7` | 取数天数（HTTP `/brief` 服务端固定 7 天；此值仅兼容保留） |

### 注入节律（5 项，本地时区）

| # | 字段 | 默认 | 说明 |
|---|---|---|---|
| 9 | `dayStartHour` | `8` | 白天窗口起始小时（0–23，含） |
| 10 | `dayEndHour` | `22` | 白天窗口结束小时（0–23，不含） |
| 11 | `dayFirstInput` | `true` | 白天窗口内「当天第一次输入」是否必定注入 |
| 12 | `injectMinIntervalMs` | `10800000` | 两次注入的最小间隔（默认 3h） |
| 13 | `maxPerDay` | 空（不限） | 每 session 每天最多注入次数；达到后当天不再注入 |

### 注入节律规则（按 session 记录状态）

1. **新会话**（首次 `agent/pre-step` step=1）→ 注入；
2. 白天窗口 `[dayStartHour, dayEndHour)` 内、且**当天第一次输入**、`dayFirstInput=true` → 注入；
3. 其余情况：距上次注入 **≥ `injectMinIntervalMs`** 才注入（夜间同样按此间隔刷新）；
4. **同一会话每轮不重复**（`agent/pre-step` step=1 内自动去重；同一时刻不重复记录）；
5. **注入失败不更新状态**：只有成功追加消息后才写 `lastInjectedAt` / `lastInjectedDay` / `count`；
6. `maxPerDay` 达到后当天不再注入（次日恢复）。

### 状态存储

每个 session 的注入状态持久化到：

```
%LOCALAPPDATA%\apca-memory\inject_status.json
```

- 字段：`schema=apca.inject.status/1`、`updated_at`、`policy`、`sessions`；每个 session：
  `{lastInjectedAt, lastInjectedDay(YYYY-MM-DD 本地), count, dayInjected}`；
- **原子写**（tmp + rename），启动时恢复；文件缺失/损坏按空状态处理，不阻塞对话；
- 可用环境变量 `APCA_INJECT_STATUS_FILE` 覆盖路径（调试/测试用）。

## 状态查询

### 优先：DSH 工具 `memory_brief_status`

插件启动时尝试通过 `ctx.tools.register(...)`（`ctx.inject(['tools'], ...)` 等待工具服务）注册只读工具 **`memory_brief_status`**：

- 参数：`sessionId`（可选，缺省用调用方 session）；
- 返回：`{sessionId, lastInjectedAt, lastInjectedDay, count, nextEligibleAt, policy}`；
- `policy`：`{dayStartHour, dayEndHour, dayFirstInput, injectMinIntervalMs, maxPerDay, injectEnabled}`；
- **只读**，不返回任何记忆内容；注册失败会被 catch（stderr 一行），不影响注入/捕获。

> 说明：工具注册代码在本机 profile 中已随插件更新，但**是否真正出现在模型工具列表需重启 DSH 后才会验证**；若该 DSH 版本不加载，则使用下面的 CLI 兜底。

### 兜底：状态文件 + `status.cjs` CLI

```powershell
node status.cjs                       # 打印全部 session 状态（人读）
node status.cjs --session <sessionId> # 只看一个 session
node status.cjs --json                # 机器读（JSON）
node status.cjs --now <epoch_ms>      # 覆盖“现在”（调试/测试用）
```

CLI 只读 `inject_status.json` 并按其 `policy` 计算 `nextEligibleAt`；损坏文件会标 `CORRUPT_OR_UNREADABLE` 且不崩。输出不含记忆内容与令牌。

## 内部自动推导（不需要配置）

| 项 | 推导规则 |
|---|---|
| `briefUrl` | `serverUrl` 去尾斜杠 + `/brief`；非法 → 视为未配置，fail-open（stderr 一行，同类只写一次） |
| sync 脚本 | `<插件目录>/sync.cjs` |
| sync node | `process.execPath`（DSH 跑在 Electron 下）+ spawn env `ELECTRON_RUN_AS_NODE=1`；没有 cmd 窗口 |
| 捕获子进程 | `spawn(node, [sync.cjs, '--once'], { cwd: 插件目录, windowsHide: true, detached: true, stdio: 'ignore', env })` + `unref()`；`syncInFlight` 保证同刻最多一个 |
| 调试覆盖（env，非用户必配） | `APCA_SYNC_NODE` / `APCA_SYNC_SCRIPT` 覆盖 node/脚本；`APCA_SYNC_DELAY_MS` 覆盖 turn-stopping 延时；`APCA_APP_ROOT` 指定 APP 根；`APCA_BRIEF_TIMEOUT_MS` 覆盖 /brief 超时；`APCA_INJECT_STATUS_FILE` 覆盖注入状态文件 |

### `sync.cjs` 的固定路径（插件调用时自动生效，也可手动调试）

| 项 | 默认 | 覆盖方式 |
|---|---|---|
| ingest 写入口 | `http://127.0.0.1:8080` | `--base=<URL>` |
| 令牌文件 | `%LOCALAPPDATA%\apca\ingest.token` | `--token-file=<FILE>` |
| 状态文件 | `%LOCALAPPDATA%\apca\sync_state.json` | `--state=<FILE>` |
| 播种文件（禁止重放历史） | 依次找 `$APCA_APP_ROOT/APCA/tmp/import_state.json` → `%LOCALAPPDATA%\apca\import_state.json` | `--import-state=<FILE>` |
| DSH 会话目录 | `<DSH_HOME>/sessions`；`DSH_HOME` = `env.DSH_HOME` 或 `%USERPROFILE%\.dsh` | `--root=<DIR>` |
| 应用根 | `env.APCA_APP_ROOT`，或开发树（插件目录父目录名为 `APCA`）自动推导 | env |

**不会重放历史**：找到播种文件时按 sid 取 `through_seq` 作为水位；播种文件都找不到时，新会话从 seq 0 开始，**已有会话先查服务端 `/ingest/v2/state` 兜底水位**，并打印一行 `[seed] ...` 说明。
状态文件原子写；每批成功后立即落盘，进程被杀也能续跑。日志只含 sid 短哈希/计数/状态码，不含正文与令牌。

## 捕获触发

- **主触发**：`agent/turn-stopping` → 延时 **1500ms**（内部常量，`APCA_SYNC_DELAY_MS` 可调）后触发一次静默同步；
- **兜底**：`agent/pre-step`（step 1）再触发一次（节流保证不会重复）；
- **兼容保留**：`session/event` 的 `turn/end` 也触发（旧行为，节流去重）；
- 节流：`syncMinIntervalMs` 窗口内最多一次；`syncInFlight` 同刻最多一个子进程；
- 失败静默：node/脚本不存在、spawn 抛错、子进程 error、退出码非 0 → 不抛异常、不影响对话，只往 stderr 写一行（同类只写一次）。

## 示例（profile）

```yaml
- insert:
    - id: apca-memory-inject
      name: './apca-memory-inject/index.js'
      config:
        # ---- 只配地址 + 令牌 ----
        serverUrl: 'http://127.0.0.1:8081'
        token: '<mcp.token>'
        # ---- 基础（可省略用默认）----
        scopes: 'private'
        enabled: true
        captureEnabled: true
        injectEnabled: true
        syncMinIntervalMs: 30000
        days: 7
        # ---- 注入节律（可省略用默认）----
        dayStartHour: 8
        dayEndHour: 22
        dayFirstInput: true
        injectMinIntervalMs: 10800000
        # maxPerDay: 6
```

## 安装

推荐用 `plugin_manager` 安装本目录为 bundle（把 `cordis.patch.yml` 里的 `__APCA_SERVER_URL__` / `__APCA_TOKEN__` 换成真实值）：

```text
install_bundle(target = file:<PLUGIN_DIR>)
```

也可以手动把上面的 insert 条目追加到 profile 的 `cordis.patch.yml`，并把插件文件放到 profile 的 `apca-memory-inject/` 目录。

## 自检

```powershell
# 插件接线（不启动 DSH；含注入节律假时钟、状态文件、工具定义、CLI、捕获 fake spawn）
$env:ELECTRON_RUN_AS_NODE='1'
& $env:DSH_NODE_EXECUTABLE .\selftest.mjs

# 状态查询
node status.cjs --json

# sync.cjs 手动调试（dry-run 不联网、不写状态；真实同步一次）
node sync.cjs --dry-run
node sync.cjs --once
```

`selftest.mjs` 不会真的执行同步脚本、不会联网、不会读写真实 `%LOCALAPPDATA%` 状态（使用临时目录与假时钟）。

## 生效与回滚

- **需重启 DSH 后生效**：插件代码/profile 修改都不会热加载；本轮只同步了文件与配置，未重启。
- 回滚：恢复 profile 的 `cordis.patch.yml` 备份，删除/移回 `apca-memory-inject/` 目录后重启 DSH；不影响记忆库与其它插件。
- 只关捕获：`captureEnabled: false`；只关注入：`injectEnabled: false`；整体停用：`enabled: false`。
- 想恢复“每轮都贴”：`injectMinIntervalMs: 0` 且 `dayFirstInput: false`、`maxPerDay` 留空（但仍受同一时刻去重）。
- 计划任务 `APCA DSH Session Sync` 保持 Disabled（插件已自带捕获，不要重新启用）。

## 限制

- 只在 `step===1` 注入；会话中途不刷新；节律状态按 session 持久化，进程重启后恢复（匿名 session 无法跨重启恢复）。
- `/brief` 内容来自 L2 切片。
- 捕获按时间窗节流，不是按事件精确去重；状态在插件进程内，DSH 重启后重新计时（对增量同步安全，脚本按服务端水位去重）。
- `sync.cjs` 需要能读到本机会话目录；令牌文件缺失时捕获静默跳过（stderr 一行），不影响注入。
- 手动 `sync.cjs` 与插件内触发同时跑由锁文件互斥，不会并发写状态。
- `memory_brief_status` 工具是否真正加载取决于 DSH 版本；本机尚未重启验证，兜底 CLI 始终可用。
