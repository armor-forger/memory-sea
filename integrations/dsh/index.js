// APCA 记忆之海 · 一个 DSH 插件（首步注入 + 会话增量捕获）
//
// 设计目标：**一个插件、一个地址 + 一个令牌**。安装本插件后只需在 profile 里填
//   serverUrl（记忆中心只读面 baseUrl）+ token，注入与捕获都由插件内部完成：
//   - 注入：首步 GET <serverUrl>/brief（Bearer token）→ 追加一条带来源的 user 消息；
//   - 捕获：turn 收尾后延时静默 spawn 插件内置的 sync.cjs → 增量写回记忆中心。
//   不再需要用户配置 briefUrl、syncNode、syncScript、syncCwd 等派生路径。
//
// 对外配置只有 8 项（其余全部内部推导；旧 briefUrl/briefToken 仅作隐藏兼容）：
//   serverUrl, token, scopes, enabled, captureEnabled, injectEnabled,
//   syncMinIntervalMs, days
//
// 内部推导：
//   - briefUrl = 去尾斜杠(serverUrl) + '/brief'（允许 baseUrl 带路径前缀）；非法 → fail-open。
//   - sync 脚本 = <插件目录>/sync.cjs；node = process.execPath（DSH 在 Electron 下，
//     spawn 时带 ELECTRON_RUN_AS_NODE=1 即等价于 node）。
//     调试可用环境变量覆盖：APCA_SYNC_NODE / APCA_SYNC_SCRIPT（不是用户必配项）。
//
// 注入机制：agent/pre-step，先让下游决策（next），进入步骤且 step===1 时追加一条
//   带 source 的 user 消息。只追加、不改系统提示；同一 session 只贴一次；
//   取数失败（超时/不可达/无内容/配置非法）就不贴，绝不阻塞对话。
//
// 捕获机制：agent/turn-stopping 后延时（默认 1500ms，env APCA_SYNC_DELAY_MS 可调）再
//   触发一次静默增量同步；agent/pre-step（step1）作兜底；兼容保留旧的
//   session/event(turn/end) 触发。同一进程内时间节流（syncMinIntervalMs，默认 30s），
//   同一刻最多一个子进程。spawn 用 detached + windowsHide + stdio:'ignore' 并 unref()：
//   不弹控制台窗口、不阻塞对话、DSH 退出后子进程自行结束。失败只写 stderr 一行。
//
// 依赖：仅 node 内置模块（fetch 用运行时全局），避免插件安装位置导致解析不到 DSH 内部包。

import { spawn } from 'node:child_process'
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { randomUUID } from 'node:crypto'

const SOURCE_KIND = 'apca-memory'
const SYNC_EVENT = 'session/event'
const SYNC_TRIGGER = 'turn/end'

const PLUGIN_DIR = path.dirname(fileURLToPath(import.meta.url))
const SYNC_SCRIPT_DEFAULT = path.join(PLUGIN_DIR, 'sync.cjs')
const TURN_STOPPING_DELAY_MS = 1500
const BRIEF_TIMEOUT_MS = 2500
const DEFAULT_SYNC_MIN_INTERVAL_MS = 30000

// ---- 注入节律默认值（本地时区）----
const INJECT_DAY_START_HOUR = 8
const INJECT_DAY_END_HOUR = 22
const INJECT_MIN_INTERVAL_MS = 3 * 60 * 60 * 1000   // 3h
const INJECT_STATUS_SCHEMA = 'apca.inject.status/1'
const STATUS_TOOL_NAME = 'memory_brief_status'

// 对外配置 + 内部/测试用隐藏项（runner/spawn/syncDelayMs/timeoutMs 等不写进 README）
const DEFAULTS = {
  // ---- 对外基础配置 ----
  serverUrl: '',
  token: '',
  scopes: 'private',
  enabled: true,
  captureEnabled: true,
  injectEnabled: true,
  syncMinIntervalMs: DEFAULT_SYNC_MIN_INTERVAL_MS,
  days: 7,
  // ---- 对外注入节律配置 ----
  dayStartHour: INJECT_DAY_START_HOUR,
  dayEndHour: INJECT_DAY_END_HOUR,
  dayFirstInput: true,
  injectMinIntervalMs: INJECT_MIN_INTERVAL_MS,
  maxPerDay: null,
  // ---- 隐藏：旧配置兼容----
  briefUrl: '',
  briefToken: '',
  // ---- 隐藏：内部/测试钩子（不对外暴露）----
  runner: null,
  spawn: null,
  syncDelayMs: null,
  timeoutMs: null,
}

// ---- 捕获状态（同一进程内共享）----
let syncSpawn = spawn          // 原生 spawn；测试可用 __setSpawnForTests 替换
let syncInFlight = false       // 同一时刻最多一个 sync 子进程
let lastSyncAtMs = 0           // 上一次尝试触发的时间（节流基准）
const syncWarned = new Set()   // 同类告警只写一行，避免每个 turn 刷屏 stderr

export function __setSpawnForTests(fn) {
  syncSpawn = typeof fn === 'function' ? fn : spawn
}

export function __resetSyncForTests() {
  syncInFlight = false
  lastSyncAtMs = 0
  syncWarned.clear()
}

function asTrimmedString(value) {
  return typeof value === 'string' ? value.trim() : ''
}

// ---------------- 只读面配置收敛（serverUrl + token → /brief）----------------

// 由 baseUrl 推导 /brief：去尾斜杠 + '/brief'，允许带路径前缀。
// 非法（空、非 http/https、不能解析、带 query/fragment）返回 ''（调用方 fail-open）。
export function deriveBriefUrl(serverUrl) {
  const raw = asTrimmedString(serverUrl)
  if (!raw) return ''
  let url
  try {
    url = new URL(raw)
  } catch {
    return ''
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return ''
  if (url.search || url.hash) return ''
  const pathname = url.pathname.replace(/\/+$/, '')
  return `${url.origin}${pathname}/brief`
}

// 解析「从哪取块」：serverUrl 优先（推导 /brief），否则隐藏兼容旧 briefUrl。
// 返回 {url, token, source, error}；error 为空串表示可用；任何异常都不抛。
export function resolveBriefEndpoint(input = {}) {
  const cfg = { ...DEFAULTS, ...input }
  const token = asTrimmedString(cfg.token) || asTrimmedString(cfg.briefToken)

  if (typeof cfg.serverUrl === 'string' && cfg.serverUrl.trim() !== '') {
    const url = deriveBriefUrl(cfg.serverUrl)
    return url
      ? { url, token, source: 'serverUrl', error: '' }
      : { url: '', token, source: 'serverUrl', error: 'invalid-serverUrl' }
  }
  if (cfg.serverUrl !== undefined && cfg.serverUrl !== null
    && typeof cfg.serverUrl !== 'string') {
    return { url: '', token, source: 'serverUrl', error: 'invalid-serverUrl' }
  }

  const legacyUrl = typeof cfg.briefUrl === 'string' ? cfg.briefUrl.trim() : ''
  if (!legacyUrl) return { url: '', token, source: 'none', error: '' }
  let parsed
  try {
    parsed = new URL(legacyUrl)
  } catch {
    parsed = null
  }
  if (!parsed || (parsed.protocol !== 'http:' && parsed.protocol !== 'https:')) {
    return { url: '', token, source: 'briefUrl', error: 'invalid-briefUrl' }
  }
  return { url: legacyUrl, token, source: 'briefUrl', error: '' }
}

function briefConfigWarning(error) {
  if (error === 'invalid-serverUrl') {
    return 'brief disabled: serverUrl is not a valid http(s) base URL'
  }
  if (error === 'invalid-briefUrl') {
    return 'brief disabled: briefUrl is not a valid http(s) URL'
  }
  return 'brief disabled: invalid configuration'
}

function briefTimeoutMs(cfg) {
  const fromCfg = Number(cfg.timeoutMs)
  if (Number.isFinite(fromCfg) && fromCfg > 0) return fromCfg
  const fromEnv = Number(process.env.APCA_BRIEF_TIMEOUT_MS)
  if (Number.isFinite(fromEnv) && fromEnv > 0) return fromEnv
  return BRIEF_TIMEOUT_MS
}

// HTTP 路径：GET (/brief) → {block}；任何异常/非 200/坏 JSON 都返回 ''（fail-open）。
async function fetchBriefBlock(cfg) {
  const endpoint = resolveBriefEndpoint(cfg)
  if (!endpoint.url) {
    if (endpoint.error) warnOnce(`brief-${endpoint.error}`, briefConfigWarning(endpoint.error))
    return ''
  }
  try {
    if (typeof fetch !== 'function') return ''
    const timeoutMs = briefTimeoutMs(cfg)
    const headers = { accept: 'application/json' }
    if (endpoint.token) {
      headers.authorization = `Bearer ${endpoint.token}`
    } else {
      warnOnce('brief-missing-token',
        'brief token not configured; request sent without Authorization')
    }
    const signal = typeof AbortSignal !== 'undefined' && AbortSignal.timeout
      ? AbortSignal.timeout(timeoutMs)
      : undefined
    const res = await fetch(endpoint.url, {
      method: 'GET',
      headers,
      signal,
      redirect: 'error',
    })
    if (!res.ok) return ''
    const data = await res.json()
    const block = data && typeof data.block === 'string' ? data.block : ''
    return block.trim()
  } catch {
    return ''
  }
}

export async function buildBlock(input = {}) {
  const cfg = { ...DEFAULTS, ...input }
  try {
    if (typeof cfg.runner === 'function') {
      return String(cfg.runner() ?? '').trim()
    }
    return await fetchBriefBlock(cfg)
  } catch {
    return ''
  }
}

function messageFor(text) {
  return {
    id: randomUUID(),
    role: 'user',
    content: [{ type: 'text', text }],
    source: {
      kind: SOURCE_KIND,
      form: 'snapshot',
      sections: [{ name: SOURCE_KIND, text }],
    },
  }
}

export { messageFor }

// ---------------- 捕获（插件内置 sync.cjs）----------------

function warnOnce(key, message) {
  if (syncWarned.has(key)) return
  syncWarned.add(key)
  try {
    process.stderr.write(`apca-memory-inject: ${message}\n`)
  } catch {
    // stderr 不可用也不能抛
  }
}

/** 真实 APP 根（仅用于把 import_state 播种路径告诉 sync.cjs；推导不到就留空）。 */
function appRootForSpawn() {
  const envRoot = asTrimmedString(process.env.APCA_APP_ROOT)
  if (envRoot) return path.resolve(envRoot)
  const parent = path.resolve(PLUGIN_DIR, '..')
  if (path.basename(parent).toLowerCase() === 'apca') return path.resolve(parent, '..')
  return ''
}

/**
 * 解析 sync 子进程启动参数：node = process.execPath（spawn 时 ELECTRON_RUN_AS_NODE=1），
 * 脚本 = 插件内置 sync.cjs；env 可覆盖 APCA_SYNC_NODE / APCA_SYNC_SCRIPT 供调试。
 */
export function resolveSyncCommand(input = {}) {
  const env = process.env
  const node = asTrimmedString(env.APCA_SYNC_NODE) || process.execPath
  const script = asTrimmedString(env.APCA_SYNC_SCRIPT) || SYNC_SCRIPT_DEFAULT
  const childEnv = { ...env, ELECTRON_RUN_AS_NODE: '1' }
  const appRoot = appRootForSpawn()
  if (appRoot) childEnv.APCA_APP_ROOT = appRoot
  return { node, script, args: [script, '--once'], env: childEnv, cwd: path.dirname(script) }
}

function captureEnabledOf(cfg) {
  if (cfg.captureEnabled !== undefined) return cfg.captureEnabled !== false
  // 隐藏兼容：task-19 的 syncEnabled 旧键
  if (cfg.syncEnabled !== undefined) return cfg.syncEnabled !== false
  return DEFAULTS.captureEnabled
}

function syncDelayMsOf(cfg) {
  const raw = Number(cfg.syncDelayMs)
  if (Number.isFinite(raw) && raw >= 0) return raw
  const envRaw = Number(process.env.APCA_SYNC_DELAY_MS)
  if (Number.isFinite(envRaw) && envRaw >= 0) return envRaw
  return TURN_STOPPING_DELAY_MS
}

function syncMinIntervalMsOf(cfg) {
  const raw = Number(cfg.syncMinIntervalMs)
  return Number.isFinite(raw) && raw >= 0 ? raw : DEFAULT_SYNC_MIN_INTERVAL_MS
}

// 触发一次静默增量同步。返回 {started, reason}，永不抛异常（便于单测与排障）。
export function maybeSyncNow(input = {}, now = Date.now()) {
  const cfg = { ...DEFAULTS, ...input }
  if (!captureEnabledOf(cfg)) return { started: false, reason: 'disabled' }
  const cmd = resolveSyncCommand(cfg)
  if (!existsSync(cmd.node)) {
    warnOnce('node-missing', 'sync skipped: sync node executable not found')
    return { started: false, reason: 'node-missing' }
  }
  if (!existsSync(cmd.script)) {
    warnOnce('script-missing', 'sync skipped: plugin sync.cjs not found')
    return { started: false, reason: 'script-missing' }
  }
  if (syncInFlight) return { started: false, reason: 'in-flight' }
  const minIntervalMs = syncMinIntervalMsOf(cfg)
  if (now - lastSyncAtMs < minIntervalMs) {
    return { started: false, reason: 'throttled' }
  }
  lastSyncAtMs = now
  syncInFlight = true

  const spawnFn = typeof cfg.spawn === 'function' ? cfg.spawn : syncSpawn
  try {
    const child = spawnFn(cmd.node, cmd.args, {
      cwd: cmd.cwd,
      windowsHide: true,     // Windows：CREATE_NO_WINDOW，不弹控制台
      detached: true,        // 独立进程组，DSH 退出/回收不影响进行中的同步
      stdio: 'ignore',       // 不接管道，避免句柄阻塞与窗口
      env: cmd.env,
    })
    if (child && typeof child.on === 'function') {
      child.on('error', () => {
        syncInFlight = false
        warnOnce('spawn-error', 'sync spawn failed')
      })
      child.on('exit', (code) => {
        syncInFlight = false
        if (typeof code === 'number' && code !== 0) {
          warnOnce('exit-nonzero', `sync exited with code ${code}`)
        }
      })
      if (typeof child.unref === 'function') child.unref()
    } else {
      // 注入的 fake spawn 可能不返回子进程：视为立即结束
      syncInFlight = false
    }
    return { started: true, reason: 'started' }
  } catch {
    syncInFlight = false
    warnOnce('spawn-throw', 'sync spawn failed')
    return { started: false, reason: 'spawn-failed' }
  }
}

// ---------------- 注入节律与状态（按 session；本地时区）----------------

const injectInFlight = new WeakSet()
const anonSessionIds = new WeakMap()
let anonSessionSeq = 0
let testNow = null

/** 测试用假时钟：传入返回毫秒的函数；传 null 恢复真实时钟。 */
export function __setNowForTests(fn) {
  testNow = typeof fn === 'function' ? fn : null
}

function injectNow() {
  return typeof testNow === 'function' ? Number(testNow()) : Date.now()
}

/** 取 session 的稳定 ID；极端情况下用进程内匿名 ID 兜底（重启后无法恢复）。 */
export function sessionIdOf(session) {
  if (session === null || typeof session !== 'object') return null
  for (const key of ['id', 'sessionId', 'key']) {
    const value = session[key]
    if (typeof value === 'string' && value.trim()) return value.trim()
  }
  const header = session.header
  if (header && typeof header === 'object' && typeof header.id === 'string' && header.id.trim()) {
    return header.id.trim()
  }
  let anon = anonSessionIds.get(session)
  if (!anon) {
    anonSessionSeq += 1
    anon = `anon:${anonSessionSeq}`
    anonSessionIds.set(session, anon)
  }
  return anon
}

function intInRange(value, fallback, min, max) {
  const n = Number(value)
  return Number.isInteger(n) && n >= min && n <= max ? n : fallback
}

/** 归一化节律策略（非法/缺失值回落默认值）。 */
export function injectPolicyOf(input = {}) {
  const cfg = { ...DEFAULTS, ...input }
  const maxRaw = cfg.maxPerDay
  const maxNum = Number(maxRaw)
  const maxPerDay = maxRaw === null || maxRaw === undefined || maxRaw === ''
    ? null
    : (Number.isFinite(maxNum) && maxNum > 0 ? Math.floor(maxNum) : null)
  return {
    dayStartHour: intInRange(cfg.dayStartHour, INJECT_DAY_START_HOUR, 0, 23),
    dayEndHour: intInRange(cfg.dayEndHour, INJECT_DAY_END_HOUR, 0, 23),
    dayFirstInput: cfg.dayFirstInput !== false,
    injectMinIntervalMs: intInRange(cfg.injectMinIntervalMs, INJECT_MIN_INTERVAL_MS, 0, Number.MAX_SAFE_INTEGER),
    maxPerDay,
    injectEnabled: cfg.injectEnabled !== false,
  }
}

function localDayKey(ms) {
  const d = new Date(ms)
  const month = String(d.getMonth() + 1).padStart(2, '0')
  const day = String(d.getDate()).padStart(2, '0')
  return `${d.getFullYear()}-${month}-${day}`
}

function localHourOf(ms) {
  return new Date(ms).getHours()
}

function nextLocalDayStart(ms) {
  const d = new Date(ms)
  return new Date(d.getFullYear(), d.getMonth(), d.getDate() + 1, 0, 0, 0, 0).getTime()
}

function inDayWindow(hour, policy) {
  if (policy.dayStartHour <= policy.dayEndHour) {
    return hour >= policy.dayStartHour && hour < policy.dayEndHour
  }
  // 跨午夜窗口（如 22 点后到次日 6 点）
  return hour >= policy.dayStartHour || hour < policy.dayEndHour
}

function todayInjectedCount(rec, day) {
  return rec && rec.lastInjectedDay === day ? (Number(rec.dayInjected) || 0) : 0
}

/** 节律判定（纯函数，假时钟可测）：是否允许此刻给该 session 注入。 */
export function injectionEligible(rec, policy, now) {
  const day = localDayKey(now)
  if (policy.maxPerDay !== null && todayInjectedCount(rec, day) >= policy.maxPerDay) return false
  if (!rec || !(Number(rec.count) > 0)) return true          // 新会话：首次注入
  if (Number(rec.lastInjectedAt) === now) return false        // 同一时刻不重复（同轮去重）
  const hour = localHourOf(now)
  if (policy.dayFirstInput && inDayWindow(hour, policy) && rec.lastInjectedDay !== day) return true
  const last = Number(rec.lastInjectedAt)
  if (!Number.isFinite(last)) return true
  return now - last >= policy.injectMinIntervalMs
}

/** 下一次可注入时间（毫秒）：已可注入则返回 now。 */
export function nextEligibleAt(rec, policy, now) {
  if (injectionEligible(rec, policy, now)) return now
  const day = localDayKey(now)
  if (policy.maxPerDay !== null && todayInjectedCount(rec, day) >= policy.maxPerDay) {
    return nextLocalDayStart(now)
  }
  const last = Number(rec.lastInjectedAt)
  let next = Number.isFinite(last) ? last + policy.injectMinIntervalMs : now
  if (policy.dayFirstInput) {
    const d = new Date(now)
    const sameDay = rec && rec.lastInjectedDay === day
    const candidate = new Date(
      d.getFullYear(), d.getMonth(), d.getDate() + (sameDay ? 1 : 0),
      policy.dayStartHour, 0, 0, 0,
    ).getTime()
    if (candidate > now && candidate < next) next = candidate
  }
  return next
}

function statusFilePath() {
  const envPath = asTrimmedString(process.env.APCA_INJECT_STATUS_FILE)
  if (envPath) return envPath
  const local = asTrimmedString(process.env.LOCALAPPDATA)
    || path.join(os.homedir() || '.', 'AppData', 'Local')
  return path.join(local, 'apca-memory', 'inject_status.json')
}

function emptyInjectStatus() {
  return { schema: INJECT_STATUS_SCHEMA, updated_at: null, policy: null, sessions: {} }
}

function normalizeInjectStatus(raw) {
  const empty = emptyInjectStatus()
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return empty
  const sessions = {}
  const source = raw.sessions && typeof raw.sessions === 'object' && !Array.isArray(raw.sessions)
    ? raw.sessions
    : {}
  for (const [sid, rec] of Object.entries(source)) {
    if (!sid || !rec || typeof rec !== 'object') continue
    const lastAt = Number(rec.lastInjectedAt)
    const count = Number(rec.count)
    const dayInjected = Number(rec.dayInjected)
    sessions[sid] = {
      lastInjectedAt: Number.isFinite(lastAt) && lastAt > 0 ? Math.floor(lastAt) : null,
      lastInjectedDay: typeof rec.lastInjectedDay === 'string' ? rec.lastInjectedDay : null,
      count: Number.isFinite(count) && count > 0 ? Math.floor(count) : 0,
      dayInjected: Number.isFinite(dayInjected) && dayInjected > 0 ? Math.floor(dayInjected) : 0,
    }
  }
  return {
    schema: INJECT_STATUS_SCHEMA,
    updated_at: typeof raw.updated_at === 'string' ? raw.updated_at : null,
    policy: raw.policy && typeof raw.policy === 'object' && !Array.isArray(raw.policy) ? raw.policy : null,
    sessions,
  }
}

/** 读状态文件；缺失/损坏按空状态处理（绝不抛错、不阻塞）。 */
export function loadInjectStatus(file = statusFilePath()) {
  try {
    if (!existsSync(file)) return emptyInjectStatus()
    return normalizeInjectStatus(JSON.parse(readFileSync(file, 'utf8')))
  } catch {
    return emptyInjectStatus()
  }
}

/** 原子写状态文件（tmp + rename）；失败返回 false，绝不抛错。 */
export function saveInjectStatus(file, status) {
  try {
    mkdirSync(path.dirname(file), { recursive: true })
    const tmp = `${file}.tmp-${process.pid}`
    writeFileSync(tmp, JSON.stringify(status, null, 2), 'utf8')
    renameSync(tmp, file)
    return true
  } catch {
    return false
  }
}

let statusCache = null
let statusCacheFile = ''

function getStatusStore() {
  const file = statusFilePath()
  if (statusCache === null || statusCacheFile !== file) {
    statusCache = loadInjectStatus(file)
    statusCacheFile = file
  }
  return { file, status: statusCache }
}

/** 测试用：清空内存状态缓存与假时钟（不删除状态文件）。 */
export function __resetInjectStatusForTests() {
  statusCache = null
  statusCacheFile = ''
  testNow = null
}

function recordInjection(sid, now, cfg) {
  const store = getStatusStore()
  const day = localDayKey(now)
  const prev = store.status.sessions[sid] || { lastInjectedDay: null, count: 0, dayInjected: 0 }
  const dayInjected = prev.lastInjectedDay === day ? (Number(prev.dayInjected) || 0) + 1 : 1
  store.status.sessions[sid] = {
    lastInjectedAt: Math.floor(now),
    lastInjectedDay: day,
    count: (Number(prev.count) || 0) + 1,
    dayInjected,
  }
  store.status.policy = injectPolicyOf(cfg)
  store.status.updated_at = new Date(now).toISOString()
  saveInjectStatus(store.file, store.status)
}

/** 状态查询结果（只读、不含记忆内容）：供 DSH 工具与 CLI 共用结构。 */
export function statusPayload(sessionId = null, options = {}) {
  const cfg = { ...DEFAULTS, ...options }
  const policy = injectPolicyOf(cfg)
  const now = Number.isFinite(Number(options.now)) ? Number(options.now) : injectNow()
  const status = loadInjectStatus(statusFilePath())
  const sid = typeof sessionId === 'string' && sessionId.trim() ? sessionId.trim() : null
  const rec = sid ? status.sessions[sid] || null : null
  const eligible = policy.injectEnabled ? injectionEligible(rec, policy, now) : false
  const next = eligible ? now : nextEligibleAt(rec, policy, now)
  return {
    sessionId: sid,
    lastInjectedAt: rec && rec.lastInjectedAt !== null
      ? new Date(rec.lastInjectedAt).toISOString()
      : null,
    lastInjectedDay: rec ? rec.lastInjectedDay : null,
    count: rec ? rec.count : 0,
    nextEligibleAt: Number.isFinite(next) ? new Date(next).toISOString() : null,
    policy: {
      dayStartHour: policy.dayStartHour,
      dayEndHour: policy.dayEndHour,
      dayFirstInput: policy.dayFirstInput,
      injectMinIntervalMs: policy.injectMinIntervalMs,
      maxPerDay: policy.maxPerDay,
      injectEnabled: policy.injectEnabled,
    },
  }
}

/**
 * 构造 DSH 工具 `memory_brief_status` 的定义（原始 ToolDefinition，不依赖 dsh-tools 包，
 * 避免 profile 安装副本解析不到 DSH 内部包）。字段与 dsh-tools 的 defineTool 输出同形。
 */
export function buildStatusToolDefinition(cfg = {}) {
  const staticCfg = { ...DEFAULTS, ...cfg }
  return {
    name: STATUS_TOOL_NAME,
    description: 'Read the memory-brief injection schedule status for a session: last injection time and day, total count, next eligible time, and the active policy. Read-only; never returns memory content.',
    parameters: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: 'Optional session id; defaults to the calling session.' },
      },
      additionalProperties: false,
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        required: ['sessionId', 'lastInjectedAt', 'lastInjectedDay', 'count', 'nextEligibleAt', 'policy'],
        properties: {
          sessionId: { oneOf: [{ type: 'string' }, { type: 'null' }] },
          lastInjectedAt: { oneOf: [{ type: 'string' }, { type: 'null' }] },
          lastInjectedDay: { oneOf: [{ type: 'string' }, { type: 'null' }] },
          count: { type: 'integer' },
          nextEligibleAt: { oneOf: [{ type: 'string' }, { type: 'null' }] },
          policy: {
            type: 'object',
            additionalProperties: false,
            required: ['dayStartHour', 'dayEndHour', 'dayFirstInput', 'injectMinIntervalMs', 'maxPerDay', 'injectEnabled'],
            properties: {
              dayStartHour: { type: 'integer' },
              dayEndHour: { type: 'integer' },
              dayFirstInput: { type: 'boolean' },
              injectMinIntervalMs: { type: 'integer' },
              maxPerDay: { oneOf: [{ type: 'integer' }, { type: 'null' }] },
              injectEnabled: { type: 'boolean' },
            },
          },
        },
      },
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    execute(args, exec) {
      let sid = args && typeof args.sessionId === 'string' && args.sessionId.trim()
        ? args.sessionId.trim()
        : null
      if (!sid && exec && exec.agent && exec.agent.session) {
        sid = sessionIdOf(exec.agent.session)
      }
      return Promise.resolve(statusPayload(sid, { ...staticCfg, now: injectNow() }))
    },
  }
}

/** 尝试把状态工具注册进 DSH（工具服务存在才注册；失败只写一行 stderr，绝不抛错）。 */
function installStatusTool(ctx, cfg) {
  const attempt = (c) => {
    try {
      const tools = c && c.tools
      if (!tools || typeof tools.register !== 'function') return false
      tools.register(buildStatusToolDefinition(cfg))
      return true
    } catch {
      warnOnce('status-tool', 'memory_brief_status registration failed; use status.cjs / inject_status.json')
      return false
    }
  }
  try {
    if (ctx && ctx.tools && typeof ctx.tools.register === 'function') return attempt(ctx)
    if (ctx && typeof ctx.inject === 'function') {
      ctx.inject(['tools'], (injected) => attempt(injected))
      return true
    }
  } catch {
    warnOnce('status-tool', 'memory_brief_status registration failed; use status.cjs / inject_status.json')
  }
  return false
}

export function apply(ctx, config = {}) {
  const cfg = { ...DEFAULTS, ...config }
  if (!cfg.enabled) return

  const inject = cfg.injectEnabled !== false
  const capture = captureEnabledOf(cfg)
  if (!inject && !capture) return

  // 状态查询：优先注册 DSH 工具 memory_brief_status（失败静默退化到状态文件 + status.cjs）
  installStatusTool(ctx, cfg)

  // 注入 + 捕获兜底共用 pre-step（注入关掉时仍保留捕获兜底）
  ctx.on('agent/pre-step', async ({ agent, step, signal }, next) => {
    const decision = await next()
    if (decision.kind === 'reject' || signal?.aborted) return decision
    if (step !== 1) return decision

    // 捕获兜底：上一个回合已结束，这里同步一次（节流由 maybeSyncNow 负责）。
    if (capture) {
      try { maybeSyncNow(cfg) } catch { /* fail-open */ }
    }
    if (!inject) return decision

    const session = agent && agent.session
    if (session && injectInFlight.has(session)) return decision
    const sid = sessionIdOf(session)
    if (!sid) return decision

    const now = injectNow()
    const policy = injectPolicyOf(cfg)
    const store = getStatusStore()
    const rec = store.status.sessions[sid] || null
    if (!injectionEligible(rec, policy, now)) return decision

    if (session) injectInFlight.add(session)
    try {
      const block = await buildBlock(cfg)
      if (!block) return decision          // 注入失败不更新状态
      recordInjection(sid, now, cfg)       // 只有成功追加消息后才记状态
      return { ...decision, messages: [...decision.messages, messageFor(block)] }
    } finally {
      if (session) injectInFlight.delete(session)
    }
  }, { prepend: true })

  if (!capture) return

  // 主触发：turn 收尾后延时同步（会话日志已提交，避免与收尾其它钩子竞争）。
  try {
    ctx.on('agent/turn-stopping', () => {
      const delay = syncDelayMsOf(cfg)
      const timer = setTimeout(() => {
        try { maybeSyncNow(cfg) } catch { /* fail-open */ }
      }, delay)
      if (timer && typeof timer.unref === 'function') timer.unref()
    })
  } catch {
    // 该版本没有此事件时，仍由 pre-step 兜底。
  }

  // 兼容保留：session/event(turn/end) 也触发（节流保证不会重复同步）。
  try {
    ctx.on(SYNC_EVENT, (...args) => {
      try {
        if (eventTypeOf(args) !== SYNC_TRIGGER) return
        maybeSyncNow(cfg)
      } catch {
        // 静默：捕获链路绝不影响对话
      }
    })
  } catch {
    // 事件名不存在时忽略。
  }
}

// 从监听回调参数里尽力取事件 type；拿不准就返回 ''（视为不触发）。
export function eventTypeOf(args) {
  const items = Array.isArray(args) ? args : [args]
  for (const item of items) {
    if (item === null || typeof item !== 'object') continue
    if (typeof item.type === 'string') return item.type
    const inner = item.event
    if (inner !== null && typeof inner === 'object' && typeof inner.type === 'string') {
      return inner.type
    }
  }
  return ''
}
