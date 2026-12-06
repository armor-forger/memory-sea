import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import {
  apply,
  buildBlock,
  buildStatusToolDefinition,
  deriveBriefUrl,
  resolveBriefEndpoint,
  resolveSyncCommand,
  eventTypeOf,
  injectionEligible,
  injectPolicyOf,
  loadInjectStatus,
  maybeSyncNow,
  nextEligibleAt,
  saveInjectStatus,
  sessionIdOf,
  statusPayload,
  __resetInjectStatusForTests,
  __resetSyncForTests,
  __setNowForTests,
  __setSpawnForTests,
} from './index.js'

const PLUGIN_DIR = fileURLToPath(new URL('.', import.meta.url))
const SYNC_CJS = fileURLToPath(new URL('./sync.cjs', import.meta.url))
const STATUS_CJS = fileURLToPath(new URL('./status.cjs', import.meta.url))
const BLOCK = '[记忆之海·最近活动]\n- 12-06 测试条目（abc123）\n（共 1 条；细节用 memory_search / memory_fetch）'

// ---- 状态文件隔离：selftest 绝不读写真实 %LOCALAPPDATA% ----
const TMP_DIR = path.join(os.tmpdir(), `apca-inject-selftest-${process.pid}`)
rmSync(TMP_DIR, { recursive: true, force: true })
mkdirSync(TMP_DIR, { recursive: true })
let statusSeq = 0
function freshStatusFile() {
  statusSeq += 1
  const file = path.join(TMP_DIR, `inject_status_${statusSeq}.json`)
  process.env.APCA_INJECT_STATUS_FILE = file
  __resetInjectStatusForTests()
  return file
}
freshStatusFile()

function makeCtx(withTools = false) {
  const handlers = new Map()
  const tools = []
  const ctx = {
    on(name, fn) {
      handlers.set(name, fn)
      return () => handlers.delete(name)
    },
  }
  if (withTools) {
    ctx.tools = {
      register(definition) {
        tools.push(definition)
        return () => {}
      },
    }
  }
  return { handlers, tools, ctx }
}

function preStepOf(handlers) {
  return handlers.get('agent/pre-step')
}

async function runStep(handlers, step, session) {
  return preStepOf(handlers)(
    { agent: { session }, step, signal: { aborted: false } },
    async () => ({ kind: 'accept', messages: [] }),
  )
}

// ---- 假时钟（本地时区）----
const at = (y, m, d, h, min = 0, s = 0) => new Date(y, m - 1, d, h, min, s, 0).getTime()
function clock(ms) {
  let t = ms
  __setNowForTests(() => t)
  return (next) => {
    if (next !== undefined) t = next
    return t
  }
}

// ================= 注入（agent/pre-step）+ 节律默认 =================
const ctxA = makeCtx()
apply(ctxA.ctx, {
  captureEnabled: false,   // 注入测试不触发真实同步
  runner: () => BLOCK,
})

const preStep = preStepOf(ctxA.handlers)
assert.ok(preStep, 'pre-step listener registered')

const sessionA = { id: 'sess-runner-a' }
const first = await runStep(ctxA.handlers, 1, sessionA)
assert.equal(first.messages.length, 1)
assert.equal(first.messages[0].role, 'user')
assert.equal(first.messages[0].source.kind, 'apca-memory')
assert.match(first.messages[0].content[0].text, /最近活动/)

const again = await runStep(ctxA.handlers, 1, sessionA)
assert.equal(again.messages.length, 0, 'same session must not inject twice')

const other = await runStep(ctxA.handlers, 1, { id: 'sess-runner-b' })
assert.equal(other.messages.length, 1, 'new session injects once')

const step2 = await runStep(ctxA.handlers, 2, { id: 'sess-runner-c' })
assert.equal(step2.messages.length, 0, 'only step 1 injects')

const rejected = await preStep(
  { agent: { session: { id: 'sess-runner-d' } }, step: 1, signal: { aborted: false } },
  async () => ({ kind: 'reject', messages: [] }),
)
assert.equal(rejected.messages.length, 0, 'reject decision untouched')

assert.equal(await buildBlock({ runner: () => '' }), '')
assert.equal(
  await buildBlock({ runner: () => { throw new Error('boom') } }),
  '',
  'fail-open',
)

// ================= serverUrl → briefUrl 推导（尾斜杠/路径前缀/非法）=================
assert.equal(deriveBriefUrl('http://127.0.0.1:8081'), 'http://127.0.0.1:8081/brief')
assert.equal(deriveBriefUrl('http://127.0.0.1:8081/'), 'http://127.0.0.1:8081/brief', '尾斜杠')
assert.equal(deriveBriefUrl('http://127.0.0.1:8081/apca'), 'http://127.0.0.1:8081/apca/brief', '路径前缀')
assert.equal(deriveBriefUrl('http://127.0.0.1:8081/apca//'), 'http://127.0.0.1:8081/apca/brief', '前缀+多余尾斜杠')
assert.equal(deriveBriefUrl('https://example.com/v1/'), 'https://example.com/v1/brief')
assert.equal(deriveBriefUrl('  http://h:1/base  '), 'http://h:1/base/brief', '去首尾空白')
for (const bad of ['', '   ', 'not-a-url', 'ftp://h/x', 'http://h/x?y=1', 'http://h/x#f', 42, null, undefined]) {
  assert.equal(deriveBriefUrl(bad), '', `非法 serverUrl → ''（${String(bad)}）`)
}

// token 优先于（隐藏兼容的）briefToken；serverUrl 优先于 legacy briefUrl
assert.deepEqual(
  resolveBriefEndpoint({ serverUrl: 'http://h:1/base/', token: 'T1', briefToken: 'T2', briefUrl: 'http://old/brief' }),
  { url: 'http://h:1/base/brief', token: 'T1', source: 'serverUrl', error: '' },
  'serverUrl 优先且 token 优先',
)
assert.equal(resolveBriefEndpoint({ serverUrl: 'http://h:1', briefToken: 'LEGACY' }).token, 'LEGACY')
assert.deepEqual(
  resolveBriefEndpoint({ briefUrl: 'http://old:2/brief', briefToken: 'B' }),
  { url: 'http://old:2/brief', token: 'B', source: 'briefUrl', error: '' },
  'legacy briefUrl 隐藏兼容',
)
assert.deepEqual(resolveBriefEndpoint({}), { url: '', token: '', source: 'none', error: '' })
assert.equal(resolveBriefEndpoint({ serverUrl: 'nope' }).error, 'invalid-serverUrl')
assert.equal(resolveBriefEndpoint({ serverUrl: 42 }).error, 'invalid-serverUrl')
assert.equal(resolveBriefEndpoint({ briefUrl: 'nope' }).error, 'invalid-briefUrl')

// 异步 stderr 捕获（配置告警在 Promise 内产生）
async function captureStderrAsync(fn) {
  const lines = []
  const orig = process.stderr.write
  process.stderr.write = (chunk) => {
    lines.push(String(chunk))
    return true
  }
  try {
    return { result: await fn(), lines }
  } finally {
    process.stderr.write = orig
  }
}

// ================= /brief HTTP（本地假服务）=================
const TOKEN_PRIMARY = 'selftest-server-token'
const TOKEN_LEGACY = 'selftest-legacy-token'
const BLOCK_SERVER = '[记忆之海·最近活动]\n- 12-06 serverUrl 条目（aaa111）\n（共 1 条；细节用 memory_search / memory_fetch）'
function makeBriefServer(prefix, token) {
  return createServer((req, res) => {
    if (req.method !== 'GET' || req.url !== `${prefix}/brief`
      || req.headers.authorization !== `Bearer ${token}`) {
      res.writeHead(401)
      res.end()
      return
    }
    res.writeHead(200, { 'content-type': 'application/json' })
    res.end(JSON.stringify({ block: BLOCK_SERVER, items: [], truncated: false, count: 1 }))
  })
}

const srvBase = makeBriefServer('', TOKEN_PRIMARY)
await new Promise((resolve) => srvBase.listen(0, '127.0.0.1', resolve))
const SERVER_BASE = `http://127.0.0.1:${srvBase.address().port}`
const srvPrefix = makeBriefServer('/apca', TOKEN_PRIMARY)
await new Promise((resolve) => srvPrefix.listen(0, '127.0.0.1', resolve))
const SERVER_PREFIX = `http://127.0.0.1:${srvPrefix.address().port}`

try {
  __resetSyncForTests()
  assert.equal(await buildBlock({ serverUrl: SERVER_BASE, token: TOKEN_PRIMARY }), BLOCK_SERVER,
    'serverUrl 推导 /brief 并带 Bearer')
  assert.equal(await buildBlock({ serverUrl: `${SERVER_BASE}/`, token: TOKEN_PRIMARY }), BLOCK_SERVER,
    'serverUrl 尾斜杠')
  assert.equal(
    await buildBlock({ serverUrl: SERVER_BASE, token: TOKEN_PRIMARY, briefToken: TOKEN_LEGACY }),
    BLOCK_SERVER, 'token 优先于 briefToken',
  )
  assert.equal(
    await buildBlock({ serverUrl: SERVER_BASE, token: 'wrong-token', briefToken: TOKEN_PRIMARY }),
    '', 'token 有值时不回退 briefToken（错误 token → 401 fail-open）',
  )
  assert.equal(await buildBlock({ serverUrl: SERVER_BASE, briefToken: TOKEN_PRIMARY }), BLOCK_SERVER,
    'token 缺省时旧 briefToken 仍可用')
  assert.equal(await buildBlock({ serverUrl: `${SERVER_PREFIX}/apca`, token: TOKEN_PRIMARY }),
    BLOCK_SERVER, 'serverUrl 带路径前缀')
  assert.equal(await buildBlock({ serverUrl: `${SERVER_PREFIX}/apca/`, token: TOKEN_PRIMARY }),
    BLOCK_SERVER, '路径前缀 + 尾斜杠')
  assert.equal(await buildBlock({ briefUrl: `${SERVER_PREFIX}/apca/brief`, briefToken: TOKEN_PRIMARY }),
    BLOCK_SERVER, 'legacy briefUrl 回退')
  const capNoToken = await captureStderrAsync(() => buildBlock({ serverUrl: SERVER_BASE }))
  assert.equal(capNoToken.result, '', '缺 token fail-open')
  assert.equal(capNoToken.lines.length, 1, '缺 token stderr 一行')
  assert.match(capNoToken.lines[0], /token not configured/)
  __resetSyncForTests()
  const capBad = await captureStderrAsync(() => buildBlock({ serverUrl: 'not-a-url' }))
  assert.equal(capBad.result, '', '非法 serverUrl fail-open')
  assert.equal(capBad.lines.length, 1, '非法 serverUrl stderr 一行')
  assert.match(capBad.lines[0], /serverUrl is not a valid/)
  const capBadAgain = await captureStderrAsync(() => buildBlock({ serverUrl: 'not-a-url' }))
  assert.equal(capBadAgain.lines.length, 0, '同类告警不重复刷 stderr')
  __resetSyncForTests()
  const capLegacyBad = await captureStderrAsync(() => buildBlock({ briefUrl: 'not-a-url' }))
  assert.equal(capLegacyBad.result, '', '非法 legacy briefUrl fail-open')
  assert.match(capLegacyBad.lines[0], /briefUrl is not a valid/)
  __resetSyncForTests()
  assert.equal(await buildBlock({}), '', '无任何取数配置 → 空块')
  assert.equal(await buildBlock({ serverUrl: '   ' }), '', '空白 serverUrl 视为未配置')

  // apply：serverUrl 生效（step1 贴一次），captureEnabled:false 不触发同步
  freshStatusFile()
  const live = makeCtx()
  apply(live.ctx, { serverUrl: SERVER_BASE, token: TOKEN_PRIMARY, captureEnabled: false })
  const preStepSrv = preStepOf(live.handlers)
  assert.ok(preStepSrv, 'serverUrl 配置注册 pre-step')
  const sessionSrv = { id: 'sess-server' }
  const srvFirst = await runStep(live.handlers, 1, sessionSrv)
  assert.equal(srvFirst.messages.length, 1, 'serverUrl 注入一次')
  assert.match(srvFirst.messages[0].content[0].text, /serverUrl 条目/)
  assert.equal((await runStep(live.handlers, 1, sessionSrv)).messages.length, 0, '同一 session 只贴一次')
  assert.equal(live.handlers.has('agent/turn-stopping'), false, 'captureEnabled:false 不注册捕获监听')

  // apply：非法 serverUrl → 不贴、不抛（fail-open）
  __resetSyncForTests()
  freshStatusFile()
  const bad = makeCtx()
  apply(bad.ctx, { serverUrl: 'not-a-url', captureEnabled: false })
  const badDecision = await captureStderrAsync(() => runStep(bad.handlers, 1, { id: 'sess-bad-url' }))
  assert.equal(badDecision.result.messages.length, 0, '非法 serverUrl 不贴')
  assert.equal(badDecision.lines.length, 1, '非法 serverUrl 仅 stderr 一行')
} finally {
  await new Promise((resolve) => srvBase.close(resolve))
  await new Promise((resolve) => srvPrefix.close(resolve))
}

// ================= 内部推导：sync.cjs / node =================
assert.ok(existsSync(SYNC_CJS), '插件内置 sync.cjs 存在')
const pkg = JSON.parse(readFileSync(fileURLToPath(new URL('./package.json', import.meta.url)), 'utf8'))
assert.ok(pkg.files.includes('sync.cjs'), 'package.json files 含 sync.cjs')
assert.ok(pkg.files.includes('status.cjs'), 'package.json files 含 status.cjs')
assert.equal(pkg.dsh.bundle.patch, './cordis.patch.yml', 'package.json 声明 bundle patch')

const cmd = resolveSyncCommand()
assert.equal(cmd.node, process.execPath, '默认 node = process.execPath（DSH 为 Electron 宿主）')
assert.equal(cmd.script, SYNC_CJS, '默认脚本 = 插件目录 sync.cjs')
assert.deepEqual(cmd.args, [SYNC_CJS, '--once'], '默认传 --once')
assert.equal(cmd.env.ELECTRON_RUN_AS_NODE, '1', 'spawn env 带 ELECTRON_RUN_AS_NODE=1')
assert.equal(cmd.cwd, PLUGIN_DIR.replace(/[\\/]$/, ''), 'cwd 为插件目录')

process.env.APCA_SYNC_NODE = '/fake/node.exe'
process.env.APCA_SYNC_SCRIPT = '/fake/sync.cjs'
try {
  const overridden = resolveSyncCommand()
  assert.equal(overridden.node, '/fake/node.exe', 'APCA_SYNC_NODE 覆盖 node')
  assert.equal(overridden.script, '/fake/sync.cjs', 'APCA_SYNC_SCRIPT 覆盖脚本')
} finally {
  delete process.env.APCA_SYNC_NODE
  delete process.env.APCA_SYNC_SCRIPT
}
assert.equal(resolveSyncCommand().script, SYNC_CJS, 'env 覆盖不残留')

// ================= 捕获（fake spawn）=================
const SYNC_CFG = {
  captureEnabled: true,
  syncMinIntervalMs: 30000,
}

// fake spawn：记录调用与参数，返回可手动触发 error/exit 的假子进程；mode='throw' 直接抛错
function makeFakeSpawn(mode = 'ok') {
  const calls = []
  const children = []
  const fake = (file, args, opts) => {
    calls.push({ file, args, opts })
    if (mode === 'throw') throw new Error('fake spawn boom')
    const listeners = new Map()
    const child = {
      on(name, fn) { listeners.set(name, fn); return child },
      unref() { child.unrefCalled = true; return child },
      emit(name, ...a) { const fn = listeners.get(name); if (fn) fn(...a) },
    }
    children.push(child)
    return child
  }
  return { calls, children, fake }
}

// 同步 stderr 捕获（fake spawn 失败路径）
function captureStderr(fn) {
  const lines = []
  const orig = process.stderr.write
  process.stderr.write = (chunk) => {
    lines.push(String(chunk))
    return true
  }
  try {
    return { result: fn(), lines }
  } finally {
    process.stderr.write = orig
  }
}

// --- 事件形状防御 ---
assert.equal(eventTypeOf([{ session: {}, event: { type: 'turn/end' } }]), 'turn/end')
assert.equal(eventTypeOf([{ type: 'turn/end' }]), 'turn/end')
assert.equal(eventTypeOf([{}, { type: 'turn/end' }]), 'turn/end')
assert.equal(eventTypeOf([{ event: { type: 'turn/end' } }]), 'turn/end')
assert.equal(eventTypeOf([{ type: 'turn/start' }]), 'turn/start')
assert.equal(eventTypeOf([null, 42, 'x', {}]), '', 'unknown shape → empty')

// --- session/event turn/end 触发（兼容保留）+ spawn 参数（无窗口/不阻塞）---
__resetSyncForTests()
const fakeA = makeFakeSpawn()
const captureA = makeCtx()
apply(captureA.ctx, { ...SYNC_CFG, spawn: fakeA.fake })
const onEvent = captureA.handlers.get('session/event')
assert.ok(onEvent, 'captureEnabled:true 注册 session/event')

onEvent({ session: {}, event: { type: 'turn/end' } })
assert.equal(fakeA.calls.length, 1, 'turn/end spawns once')
assert.equal(fakeA.calls[0].file, process.execPath, 'spawns process.execPath（Electron 宿主）')
assert.deepEqual(fakeA.calls[0].args, [SYNC_CJS, '--once'], '直接 run 内置 sync.cjs --once（无 shell）')
assert.equal(fakeA.calls[0].opts.windowsHide, true, 'windowsHide（无 CMD 窗口）')
assert.equal(fakeA.calls[0].opts.detached, true, 'detached')
assert.equal(fakeA.calls[0].opts.stdio, 'ignore', 'stdio ignore（不阻塞、无管道）')
assert.equal(fakeA.calls[0].opts.env.ELECTRON_RUN_AS_NODE, '1', '子进程 env 带 ELECTRON_RUN_AS_NODE')
assert.equal(fakeA.children[0].unrefCalled, true, 'unref called')

onEvent({ session: {}, event: { type: 'turn/start' } })
onEvent({ session: {}, event: { type: 'assistant/message' } })
onEvent({ session: {}, event: { type: 'tool/call' } })
assert.equal(fakeA.calls.length, 1, 'non turn/end does not trigger')

fakeA.children[0].emit('exit', 0)
onEvent({ session: {}, event: { type: 'turn/end' } })
assert.equal(fakeA.calls.length, 1, 'throttled within window')

// --- turn-stopping 延时触发（缩短延时便于测试）---
__resetSyncForTests()
const fakeTS = makeFakeSpawn()
const captureTS = makeCtx()
apply(captureTS.ctx, { ...SYNC_CFG, spawn: fakeTS.fake, syncDelayMs: 20 })
const onTurnStopping = captureTS.handlers.get('agent/turn-stopping')
assert.ok(onTurnStopping, 'captureEnabled:true 注册 agent/turn-stopping')
onTurnStopping()
assert.equal(fakeTS.calls.length, 0, 'turn-stopping 不立即 spawn（延时中）')
await new Promise((r) => setTimeout(r, 80))
assert.equal(fakeTS.calls.length, 1, 'turn-stopping 延时后 spawn 一次')
assert.equal(fakeTS.calls[0].opts.windowsHide, true, 'turn-stopping spawn 同样无窗口')
fakeTS.children[0].emit('exit', 0)

// --- pre-step 兜底触发（injectEnabled:false 时仍捕获）---
__resetSyncForTests()
const fakePS = makeFakeSpawn()
const capturePS = makeCtx()
apply(capturePS.ctx, { ...SYNC_CFG, injectEnabled: false, spawn: fakePS.fake })
assert.ok(capturePS.handlers.get('agent/pre-step'), 'injectEnabled:false 时 pre-step 仍注册（捕获兜底）')
const psDecision = await runStep(capturePS.handlers, 1, { id: 'sess-capture-fallback' })
assert.equal(psDecision.messages.length, 0, 'injectEnabled:false 不注入')
assert.equal(fakePS.calls.length, 1, 'pre-step 兜底触发同步')
fakePS.children[0].emit('exit', 0)

// --- 并发保护：同一时刻最多一个子进程；退出后时间窗内仍节流 ---
const NOW0 = Date.now()
__resetSyncForTests()
const fakeC = makeFakeSpawn()
__setSpawnForTests(fakeC.fake)
const c1 = maybeSyncNow({ ...SYNC_CFG, syncMinIntervalMs: 0 }, NOW0)
assert.equal(c1.started, true, 'global fake spawn used')
assert.equal(fakeC.calls.length, 1)
const c2 = maybeSyncNow({ ...SYNC_CFG, syncMinIntervalMs: 0 }, NOW0 + 1)
assert.equal(c2.reason, 'in-flight', 'only one sync child at a time')
fakeC.children[0].emit('exit', 0)
const c3 = maybeSyncNow({ ...SYNC_CFG, syncMinIntervalMs: 30_000 }, NOW0 + 2)
assert.equal(c3.reason, 'throttled', 'window applies after exit')
__setSpawnForTests(null)

// --- 失败静默：fake spawn 抛错 / 子进程 error / exit 非 0 都不影响 hook ---
__resetSyncForTests()
const throwing = makeFakeSpawn('throw')
const capA = captureStderr(() => maybeSyncNow({ ...SYNC_CFG, spawn: throwing.fake }))
assert.equal(capA.result.started, false)
assert.equal(capA.result.reason, 'spawn-failed')
assert.equal(capA.lines.length, 1, 'stderr one line on spawn throw')
assert.match(capA.lines[0], /sync spawn failed/)

__resetSyncForTests()
const errChild = makeFakeSpawn()
const capB = captureStderr(() => {
  const r = maybeSyncNow({ ...SYNC_CFG, spawn: errChild.fake })
  assert.equal(r.started, true)
  errChild.children[0].emit('error', new Error('boom'))
  errChild.children[0].emit('exit', 1)
})
assert.equal(capB.lines.length, 2, 'error + non-zero exit each one stderr line')

__resetSyncForTests()
const throwing2 = makeFakeSpawn('throw')
const captureD = makeCtx()
apply(captureD.ctx, { ...SYNC_CFG, spawn: throwing2.fake })
const hookEvent = captureD.handlers.get('session/event')
const capC = captureStderr(() => { hookEvent({ type: 'turn/end' }) })
assert.equal(capC.lines.length, 1, 'hook swallows spawn failure (stderr only)')
assert.doesNotThrow(() => hookEvent({ type: 'turn/end' }))

// --- 脚本/节点不存在：静默跳过 + stderr 仅一行（同类不重复刷）---
__resetSyncForTests()
const capD = captureStderr(() => {
  process.env.APCA_SYNC_SCRIPT = '/definitely/not/here/sync.cjs'
  try {
    const r = maybeSyncNow({ ...SYNC_CFG })
    assert.equal(r.started, false)
    assert.equal(r.reason, 'script-missing')
  } finally {
    delete process.env.APCA_SYNC_SCRIPT
  }
})
assert.equal(capD.lines.length, 1, 'missing script → one stderr line')
const capE = captureStderr(() => {
  process.env.APCA_SYNC_SCRIPT = '/definitely/not/here/sync.cjs'
  try { maybeSyncNow({ ...SYNC_CFG }) } finally { delete process.env.APCA_SYNC_SCRIPT }
})
assert.equal(capE.lines.length, 0, 'same warning not repeated every turn')
const capF = captureStderr(() => {
  process.env.APCA_SYNC_NODE = '/definitely/not/here/node.exe'
  try {
    const r = maybeSyncNow({ ...SYNC_CFG })
    assert.equal(r.reason, 'node-missing')
  } finally {
    delete process.env.APCA_SYNC_NODE
  }
})
assert.equal(capF.lines.length, 1, 'missing node → one stderr line')

// --- 开关：captureEnabled / injectEnabled / enabled ---
__resetSyncForTests()
const handlersOff = makeCtx()
apply(handlersOff.ctx, { serverUrl: SERVER_BASE, token: TOKEN_PRIMARY, captureEnabled: false })
assert.equal(handlersOff.handlers.has('session/event'), false, 'captureEnabled:false → no session/event')
assert.equal(handlersOff.handlers.has('agent/turn-stopping'), false, 'captureEnabled:false → no turn-stopping')
assert.ok(handlersOff.handlers.has('agent/pre-step'), 'injectEnabled 默认 true → pre-step 注册')
assert.equal(maybeSyncNow({ captureEnabled: false }).reason, 'disabled')

__resetSyncForTests()
const handlersDisabled = makeCtx(true)
apply(handlersDisabled.ctx, { serverUrl: SERVER_BASE, token: TOKEN_PRIMARY, enabled: false })
assert.equal(handlersDisabled.handlers.size, 0, 'enabled:false → 不注册任何监听')
assert.equal(handlersDisabled.tools.length, 0, 'enabled:false → 不注册状态工具')

__resetSyncForTests()
const handlersNoBoth = makeCtx()
apply(handlersNoBoth.ctx, { injectEnabled: false, captureEnabled: false })
assert.equal(handlersNoBoth.handlers.size, 0, '注入与捕获都关 → 不注册监听')

__resetSyncForTests()

// ================= 注入节律（策略纯函数 + 假时钟）=================
const DEFAULT_POLICY = injectPolicyOf({})
assert.deepEqual(DEFAULT_POLICY, {
  dayStartHour: 8,
  dayEndHour: 22,
  dayFirstInput: true,
  injectMinIntervalMs: 10800000,
  maxPerDay: null,
  injectEnabled: true,
}, '默认节律策略')
assert.equal(injectPolicyOf({ dayStartHour: 99, dayEndHour: 'x' }).dayStartHour, 8, '非法小时回落默认')
assert.equal(injectPolicyOf({ dayStartHour: 9, dayEndHour: 23, dayFirstInput: false, injectMinIntervalMs: 1000, maxPerDay: 3 }).dayStartHour, 9)
assert.equal(injectPolicyOf({ maxPerDay: 0 }).maxPerDay, null, 'maxPerDay<=0 视为不限制')
assert.equal(injectPolicyOf({ maxPerDay: 2 }).maxPerDay, 2)

const TODAY = at(2026, 12, 6, 10, 0)          // 2026-12-06 10:00 本地
const recTodayNoon = { lastInjectedAt: at(2026, 12, 6, 10, 0), lastInjectedDay: '2026-12-06', count: 1, dayInjected: 1 }

// 新会话 → 可注入
assert.equal(injectionEligible(null, DEFAULT_POLICY, TODAY), true, '新会话可注入')
// 白天已注入、3h 内 → 跳过（当天已非首刷）
assert.equal(injectionEligible(recTodayNoon, DEFAULT_POLICY, at(2026, 12, 6, 12, 59)), false, '3h 内跳过')
// ≥3h → 刷新
assert.equal(injectionEligible(recTodayNoon, DEFAULT_POLICY, at(2026, 12, 6, 13, 1)), true, '≥3h 后刷新')
// 夜间 3h 内跳过、≥3h 后刷新（夜间仅靠间隔规则）
const recNight = { lastInjectedAt: at(2026, 12, 6, 20, 0), lastInjectedDay: '2026-12-06', count: 1, dayInjected: 1 }
assert.equal(injectionEligible(recNight, DEFAULT_POLICY, at(2026, 12, 6, 21, 30)), false, '夜间 3h 内跳过')
assert.equal(injectionEligible(recNight, DEFAULT_POLICY, at(2026, 12, 6, 23, 30)), true, '夜间 ≥3h 后刷新')
// 白天首刷：interval 拉长到 20h，昨天 21:00 注入
const recYesterday = { lastInjectedAt: at(2026, 12, 5, 21, 0), lastInjectedDay: '2026-12-05', count: 1, dayInjected: 1 }
const longInterval = { ...DEFAULT_POLICY, injectMinIntervalMs: 20 * 3600 * 1000 }
assert.equal(injectionEligible(recYesterday, { ...longInterval, dayFirstInput: true }, at(2026, 12, 6, 8, 30)), true, '白天首刷注入')
assert.equal(injectionEligible(recYesterday, { ...longInterval, dayFirstInput: false }, at(2026, 12, 6, 8, 30)), false, 'dayFirstInput=false 不首刷')
// maxPerDay 截断
const recMax = { lastInjectedAt: at(2026, 12, 6, 9, 0), lastInjectedDay: '2026-12-06', count: 2, dayInjected: 2 }
assert.equal(injectionEligible(recMax, { ...DEFAULT_POLICY, maxPerDay: 2 }, at(2026, 12, 6, 18, 0)), false, 'maxPerDay 截断')
assert.equal(injectionEligible(recMax, { ...DEFAULT_POLICY, maxPerDay: null }, at(2026, 12, 6, 18, 0)), true, 'maxPerDay 缺省不限制')
// 同一时刻不重复
assert.equal(injectionEligible(recTodayNoon, DEFAULT_POLICY, recTodayNoon.lastInjectedAt), false, '同一时刻不重复')
// nextEligibleAt
assert.equal(nextEligibleAt(null, DEFAULT_POLICY, TODAY), TODAY, '可注入时 next=now')
assert.ok(nextEligibleAt(recTodayNoon, DEFAULT_POLICY, at(2026, 12, 6, 11, 0)) > at(2026, 12, 6, 11, 0), '不可注入时 next>now')
assert.ok(nextEligibleAt(recMax, { ...DEFAULT_POLICY, maxPerDay: 2 }, at(2026, 12, 6, 18, 0)) >= at(2026, 12, 7, 0, 0), 'maxPerDay 后次日起')

// sessionIdOf：真实 id 优先，无 id 时同对象稳定匿名
assert.equal(sessionIdOf({ id: 'session-abc' }), 'session-abc')
assert.equal(sessionIdOf({ sessionId: 'session-def' }), 'session-def')
const anonObj = {}
assert.equal(sessionIdOf(anonObj), sessionIdOf(anonObj), '匿名 session id 稳定')
assert.match(sessionIdOf(anonObj), /^anon:\d+$/)
assert.equal(sessionIdOf(null), null)

// ================= 注入节律（apply 集成 + 状态文件）=================
__resetSyncForTests()

// 1) 新会话注入 + 状态落盘
const fileSched = freshStatusFile()
const clockSched = clock(at(2026, 12, 6, 10, 0))
const schedCtx = makeCtx()
apply(schedCtx.ctx, { captureEnabled: false, runner: () => BLOCK })
const schedSession = { id: 'sess-sched-1' }
const s1 = await runStep(schedCtx.handlers, 1, schedSession)
assert.equal(s1.messages.length, 1, '新会话注入')
let fileStatus = loadInjectStatus(fileSched)
assert.equal(fileStatus.sessions['sess-sched-1'].count, 1, '状态 count=1')
assert.equal(fileStatus.sessions['sess-sched-1'].lastInjectedDay, '2026-12-06', '状态记录本地日期')
assert.ok(fileStatus.policy && fileStatus.policy.injectMinIntervalMs === 10800000, '状态文件含 policy')

// 2) 同会话 30 分钟后（3h 内）→ 跳过
clockSched(at(2026, 12, 6, 10, 30))
assert.equal((await runStep(schedCtx.handlers, 1, schedSession)).messages.length, 0, '3h 内跳过')

// 3) 重启恢复：清内存后从状态文件恢复，3h 后 → 刷新
__resetInjectStatusForTests()
clockSched(at(2026, 12, 6, 13, 5))
const s3 = await runStep(schedCtx.handlers, 1, schedSession)
assert.equal(s3.messages.length, 1, '≥3h 后刷新（重启后从文件恢复）')
assert.equal(loadInjectStatus(fileSched).sessions['sess-sched-1'].count, 2, 'count=2')

// 4) 注入失败不更新状态：新会话先失败，再成功
const fileFail = freshStatusFile()
const failClock = clock(at(2026, 12, 6, 10, 0))
let failMode = true
const failCtx = makeCtx()
apply(failCtx.ctx, {
  captureEnabled: false,
  runner: () => (failMode ? '' : BLOCK),
})
const failSession = { id: 'sess-fail' }
assert.equal((await runStep(failCtx.handlers, 1, failSession)).messages.length, 0, '失败不贴')
assert.equal(loadInjectStatus(fileFail).sessions['sess-fail'], undefined, '失败不写状态')
failMode = false
assert.equal((await runStep(failCtx.handlers, 1, failSession)).messages.length, 1, '下次成功仍可注入')
assert.equal(loadInjectStatus(fileFail).sessions['sess-fail'].count, 1, '成功后写状态')

// 5) maxPerDay 截断（集成）
const fileMax = freshStatusFile()
const maxClock = clock(at(2026, 12, 6, 10, 0))
const maxCtx = makeCtx()
apply(maxCtx.ctx, { captureEnabled: false, runner: () => BLOCK, maxPerDay: 2 })
const maxSession = { id: 'sess-max' }
assert.equal((await runStep(maxCtx.handlers, 1, maxSession)).messages.length, 1, 'maxPerDay 第 1 次')
maxClock(at(2026, 12, 6, 13, 1))
assert.equal((await runStep(maxCtx.handlers, 1, maxSession)).messages.length, 1, 'maxPerDay 第 2 次')
maxClock(at(2026, 12, 6, 17, 0))
assert.equal((await runStep(maxCtx.handlers, 1, maxSession)).messages.length, 0, 'maxPerDay 达到后截断')
assert.equal(loadInjectStatus(fileMax).sessions['sess-max'].dayInjected, 2, '当天注入计数=2')

// 6) dayFirstInput 集成：昨天 21:00 注入、20h 间隔、今天 08:30
const seedYesterday = (file) => {
  __resetInjectStatusForTests()
  saveInjectStatus(file, {
    schema: 'apca.inject.status/1',
    updated_at: '2026-12-05T13:00:00.000Z',
    policy: { dayStartHour: 8, dayEndHour: 22, dayFirstInput: true, injectMinIntervalMs: 20 * 3600 * 1000, maxPerDay: null, injectEnabled: true },
    sessions: {
      'sess-dayfirst': {
        lastInjectedAt: at(2026, 12, 5, 21, 0),
        lastInjectedDay: '2026-12-05',
        count: 1,
        dayInjected: 1,
      },
    },
  })
}
const fileFirst = freshStatusFile()
seedYesterday(fileFirst)
clock(at(2026, 12, 6, 8, 30))
const firstCtx = makeCtx()
apply(firstCtx.ctx, {
  captureEnabled: false, runner: () => BLOCK,
  injectMinIntervalMs: 20 * 3600 * 1000, dayFirstInput: false,
})
assert.equal((await runStep(firstCtx.handlers, 1, { id: 'sess-dayfirst' })).messages.length, 0, 'dayFirstInput=false 不首刷')
__resetInjectStatusForTests()
clock(at(2026, 12, 6, 8, 30))
const firstCtx2 = makeCtx()
apply(firstCtx2.ctx, {
  captureEnabled: false, runner: () => BLOCK,
  injectMinIntervalMs: 20 * 3600 * 1000, dayFirstInput: true,
})
assert.equal((await runStep(firstCtx2.handlers, 1, { id: 'sess-dayfirst' })).messages.length, 1, 'dayFirstInput=true 首刷注入')

// 7) 状态文件：读写/损坏/原子
const fileIO = freshStatusFile()
assert.equal(loadInjectStatus(fileIO).sessions && Object.keys(loadInjectStatus(fileIO).sessions).length, 0, '缺失状态文件 → 空')
assert.equal(saveInjectStatus(fileIO, {
  schema: 'apca.inject.status/1', updated_at: 'x', policy: null,
  sessions: { 'sess-io': { lastInjectedAt: 1, lastInjectedDay: '2026-12-06', count: 1, dayInjected: 1 } },
}), true, '状态写入成功')
const ioStatus = loadInjectStatus(fileIO)
assert.equal(ioStatus.sessions['sess-io'].count, 1, '状态读回')
assert.equal(existsSync(`${fileIO}.tmp-${process.pid}`), false, '原子写无残留 tmp')
writeFileSync(fileIO, '{not json', 'utf8')
assert.deepEqual(loadInjectStatus(fileIO).sessions, {}, '损坏状态文件 → 空状态（不阻塞）')
const emptyFile = freshStatusFile()
assert.deepEqual(loadInjectStatus(emptyFile).sessions, {}, '缺失状态文件 → 空')

// 8) statusPayload 结构
const filePayload = freshStatusFile()
__resetInjectStatusForTests()
saveInjectStatus(filePayload, {
  schema: 'apca.inject.status/1', updated_at: '2026-12-06T02:00:00.000Z', policy: null,
  sessions: { 'sess-payload': { lastInjectedAt: at(2026, 12, 6, 10, 0), lastInjectedDay: '2026-12-06', count: 3, dayInjected: 1 } },
})
const payload = statusPayload('sess-payload', {
  now: at(2026, 12, 6, 11, 0),
  dayStartHour: 8, dayEndHour: 22, dayFirstInput: true, injectMinIntervalMs: 10800000, maxPerDay: 5,
})
assert.equal(payload.sessionId, 'sess-payload')
assert.equal(payload.lastInjectedAt, new Date(at(2026, 12, 6, 10, 0)).toISOString())
assert.equal(payload.lastInjectedDay, '2026-12-06')
assert.equal(payload.count, 3)
assert.equal(payload.nextEligibleAt, new Date(at(2026, 12, 6, 13, 0)).toISOString(), 'nextEligibleAt=last+3h')
assert.deepEqual(Object.keys(payload.policy).sort(), ['dayEndHour', 'dayFirstInput', 'dayStartHour', 'injectEnabled', 'injectMinIntervalMs', 'maxPerDay'])
const payloadNew = statusPayload('sess-never', { now: at(2026, 12, 6, 10, 0) })
assert.equal(payloadNew.count, 0)
assert.equal(payloadNew.lastInjectedAt, null)
assert.equal(payloadNew.nextEligibleAt, new Date(at(2026, 12, 6, 10, 0)).toISOString(), '新会话 next=now')

// ================= 状态查询：DSH 工具（memory_brief_status）=================
const toolDef = buildStatusToolDefinition({ dayStartHour: 9 })
assert.equal(toolDef.name, 'memory_brief_status', '工具名')
assert.equal(toolDef.parameters.type, 'object')
assert.equal(toolDef.parameters.properties.sessionId.type, 'string')
assert.equal(toolDef.output.schema.type, 'object')
assert.equal(toolDef.output.schema.additionalProperties, false)
assert.deepEqual(toolDef.output.schema.required.sort(), ['count', 'lastInjectedAt', 'lastInjectedDay', 'nextEligibleAt', 'policy', 'sessionId'].sort())
assert.equal(typeof toolDef.output.render, 'function')
const rendered = toolDef.output.render({}, payload)
assert.equal(rendered.length, 1)
assert.equal(rendered[0].type, 'text')
assert.equal(JSON.parse(rendered[0].text).sessionId, 'sess-payload')

const toolPayload = await toolDef.execute({ sessionId: 'sess-payload' }, {})
assert.equal(toolPayload.sessionId, 'sess-payload')
assert.equal(toolPayload.count, 3)

// apply 时注册到 ctx.tools（若存在）
const fileTool = freshStatusFile()
clock(at(2026, 12, 6, 10, 0))
const toolCtx = makeCtx(true)
apply(toolCtx.ctx, { captureEnabled: false, runner: () => BLOCK })
assert.equal(toolCtx.tools.length, 1, 'apply 注册 memory_brief_status')
assert.equal(toolCtx.tools[0].name, 'memory_brief_status')
const viaExec = await toolCtx.tools[0].execute({}, { agent: { session: { id: 'sess-sched-1' } } })
assert.equal(viaExec.sessionId, 'sess-sched-1', '工具默认取调用方 session')
assert.equal(viaExec.count, 0, '新状态文件里该 session 尚无注入记录')

// 注册失败必须 catch：apply 不抛、stderr 一行
__resetSyncForTests()
const registerFailCtx = {
  on() { return () => {} },
  inject(_deps, callback) {
    callback({ tools: { register() { throw new Error('register boom') } } })
  },
}
const capRegister = captureStderr(() => {
  assert.doesNotThrow(() => apply(registerFailCtx, { captureEnabled: false, runner: () => BLOCK }))
})
assert.equal(capRegister.lines.length, 1, '注册失败 stderr 一行')
assert.match(capRegister.lines[0], /registration failed/)
// 没有 tools/inject 的 ctx 也不能抛
assert.doesNotThrow(() => apply({ on() {} }, { captureEnabled: false, runner: () => BLOCK }))

// 工具服务晚到时通过 ctx.inject(['tools']) 注册（cordis 可选服务模式）
__resetSyncForTests()
const lateTools = []
const lateCtx = {
  on() { return () => {} },
  inject(deps, callback) {
    assert.deepEqual(deps, ['tools'], 'inject 依赖为 tools')
    callback({ tools: { register(definition) { lateTools.push(definition); return () => {} } } })
  },
}
apply(lateCtx, { captureEnabled: false, runner: () => BLOCK })
assert.equal(lateTools.length, 1, 'ctx.inject 模式注册 memory_brief_status')
assert.equal(lateTools[0].name, 'memory_brief_status')

// ================= 状态查询 CLI（status.cjs）=================
const fileCli = freshStatusFile()
__resetInjectStatusForTests()
saveInjectStatus(fileCli, {
  schema: 'apca.inject.status/1', updated_at: '2026-12-06T02:00:00.000Z', policy: null,
  sessions: {
    'sess-cli-a': { lastInjectedAt: at(2026, 12, 6, 10, 0), lastInjectedDay: '2026-12-06', count: 2, dayInjected: 2 },
    'sess-cli-b': { lastInjectedAt: at(2026, 12, 5, 9, 0), lastInjectedDay: '2026-12-05', count: 1, dayInjected: 1 },
  },
})
function runCli(args, extraEnv = {}) {
  return spawnSync(process.execPath, [STATUS_CJS, ...args], {
    encoding: 'utf8',
    env: {
      ...process.env,
      ELECTRON_RUN_AS_NODE: '1',
      APCA_INJECT_STATUS_FILE: fileCli,
      ...extraEnv,
    },
  })
}
const cliJson = runCli(['--json', '--now', String(at(2026, 12, 6, 11, 0))])
assert.equal(cliJson.status, 0, 'status.cjs --json exit 0')
const cliOutput = JSON.parse(cliJson.stdout)
assert.equal(cliOutput.sessionCount, 2, 'CLI sessions 数量')
assert.equal(cliOutput.sessions['sess-cli-a'].count, 2)
assert.equal(cliOutput.sessions['sess-cli-a'].sessionId, 'sess-cli-a')
assert.equal(cliOutput.sessions['sess-cli-a'].lastInjectedDay, '2026-12-06')
assert.equal(cliOutput.sessions['sess-cli-a'].nextEligibleAt, new Date(at(2026, 12, 6, 13, 0)).toISOString())
assert.ok(cliOutput.policy && cliOutput.policy.dayStartHour === 8, 'CLI 输出 policy')
const cliOne = runCli(['--json', '--session', 'sess-cli-b', '--now', String(at(2026, 12, 6, 11, 0))])
assert.equal(JSON.parse(cliOne.stdout).session.count, 1)
const cliHuman = runCli(['--now', String(at(2026, 12, 6, 11, 0))])
assert.equal(cliHuman.status, 0)
assert.match(cliHuman.stdout, /sessions: 2/)
assert.match(cliHuman.stdout, /sess-cli-a/)
// 损坏文件：CLI 不崩，标 CORRUPT_OR_UNREADABLE
const corruptedFile = freshStatusFile()
writeFileSync(corruptedFile, '{oops', 'utf8')
const cliCorrupt = spawnSync(process.execPath, [STATUS_CJS, '--json'], {
  encoding: 'utf8',
  env: { ...process.env, ELECTRON_RUN_AS_NODE: '1', APCA_INJECT_STATUS_FILE: corruptedFile },
})
assert.equal(cliCorrupt.status, 0, '损坏状态文件 CLI 不崩')
assert.equal(JSON.parse(cliCorrupt.stdout).error, 'CORRUPT_OR_UNREADABLE')

// ================= 收尾 =================
__resetSyncForTests()
__resetInjectStatusForTests()
delete process.env.APCA_BRIEF_TIMEOUT_MS

// ================= 真实 /brief 冒烟（可选）=================
if (process.env.APCA_SMOKE_SERVER_URL) {
  const real = await buildBlock({
    serverUrl: process.env.APCA_SMOKE_SERVER_URL,
    token: process.env.APCA_SMOKE_TOKEN,
    timeoutMs: 5000,
  })
  assert.match(real, /最近活动/, 'real /brief smoke')
  console.log('SMOKE OK', real.split('\n').length, 'lines')
}

rmSync(TMP_DIR, { recursive: true, force: true })
console.log('SELFTEST OK')
