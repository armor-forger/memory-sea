#!/usr/bin/env node
'use strict'
/*
 * status.cjs — 查询「最近活动」注入节律状态（只读，不含记忆内容）。
 *
 * 插件把每个 session 的注入状态原子写到：
 *   %LOCALAPPDATA%\apca-memory\inject_status.json
 * 本 CLI 读取它并按当前节律策略计算 nextEligibleAt。
 *
 * 用法：
 *   node status.cjs                       # 打印全部 session 状态（人读）
 *   node status.cjs --session <id>        # 只看一个 session
 *   node status.cjs --json                # 机器读（JSON）
 *   node status.cjs --now <epoch_ms>      # 覆盖“现在”（调试/测试用）
 *
 * 可用 APCA_INJECT_STATUS_FILE 环境变量覆盖状态文件路径。
 * 只输出时间/计数/策略，绝不输出记忆内容或令牌。
 */

const fs = require('fs')
const path = require('path')
const os = require('os')

const SCHEMA = 'apca.inject.status/1'
const POLICY_DEFAULTS = {
  dayStartHour: 8,
  dayEndHour: 22,
  dayFirstInput: true,
  injectMinIntervalMs: 3 * 60 * 60 * 1000,
  maxPerDay: null,
  injectEnabled: true,
}

function statusFilePath() {
  const envPath = (process.env.APCA_INJECT_STATUS_FILE || '').trim()
  if (envPath) return envPath
  const local = (process.env.LOCALAPPDATA || '').trim()
    || path.join(os.homedir() || '.', 'AppData', 'Local')
  return path.join(local, 'apca-memory', 'inject_status.json')
}

function emptyStatus() {
  return { schema: SCHEMA, updated_at: null, policy: null, sessions: {} }
}

function normalizeStatus(raw) {
  const empty = emptyStatus()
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
    schema: SCHEMA,
    updated_at: typeof raw.updated_at === 'string' ? raw.updated_at : null,
    policy: raw.policy && typeof raw.policy === 'object' && !Array.isArray(raw.policy) ? raw.policy : null,
    sessions,
  }
}

function readStatus(file) {
  let exists = false
  try {
    exists = fs.existsSync(file)
    if (!exists) return { exists: false, status: emptyStatus(), error: null }
    const raw = JSON.parse(fs.readFileSync(file, 'utf8'))
    return { exists: true, status: normalizeStatus(raw), error: null }
  } catch (e) {
    return { exists, status: emptyStatus(), error: 'CORRUPT_OR_UNREADABLE' }
  }
}

function intInRange(value, fallback, min, max) {
  const n = Number(value)
  return Number.isInteger(n) && n >= min && n <= max ? n : fallback
}

function policyOf(stored) {
  const cfg = { ...POLICY_DEFAULTS, ...(stored && typeof stored === 'object' ? stored : {}) }
  const maxRaw = cfg.maxPerDay
  const maxNum = Number(maxRaw)
  const maxPerDay = maxRaw === null || maxRaw === undefined || maxRaw === ''
    ? null
    : (Number.isFinite(maxNum) && maxNum > 0 ? Math.floor(maxNum) : null)
  return {
    dayStartHour: intInRange(cfg.dayStartHour, POLICY_DEFAULTS.dayStartHour, 0, 23),
    dayEndHour: intInRange(cfg.dayEndHour, POLICY_DEFAULTS.dayEndHour, 0, 23),
    dayFirstInput: cfg.dayFirstInput !== false,
    injectMinIntervalMs: intInRange(cfg.injectMinIntervalMs, POLICY_DEFAULTS.injectMinIntervalMs, 0, Number.MAX_SAFE_INTEGER),
    maxPerDay,
    injectEnabled: cfg.injectEnabled !== false,
  }
}

function localDayKey(ms) {
  const d = new Date(ms)
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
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
  return hour >= policy.dayStartHour || hour < policy.dayEndHour
}

function todayInjectedCount(rec, day) {
  return rec && rec.lastInjectedDay === day ? (Number(rec.dayInjected) || 0) : 0
}

function injectionEligible(rec, policy, now) {
  const day = localDayKey(now)
  if (policy.maxPerDay !== null && todayInjectedCount(rec, day) >= policy.maxPerDay) return false
  if (!rec || !(Number(rec.count) > 0)) return true
  if (Number(rec.lastInjectedAt) === now) return false
  const hour = localHourOf(now)
  if (policy.dayFirstInput && inDayWindow(hour, policy) && rec.lastInjectedDay !== day) return true
  const last = Number(rec.lastInjectedAt)
  if (!Number.isFinite(last)) return true
  return now - last >= policy.injectMinIntervalMs
}

function nextEligibleAt(rec, policy, now) {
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

function payloadFor(sid, rec, policy, now) {
  const eligible = policy.injectEnabled ? injectionEligible(rec, policy, now) : false
  const next = eligible ? now : nextEligibleAt(rec, policy, now)
  return {
    sessionId: sid,
    lastInjectedAt: rec && rec.lastInjectedAt !== null ? new Date(rec.lastInjectedAt).toISOString() : null,
    lastInjectedDay: rec ? rec.lastInjectedDay : null,
    count: rec ? rec.count : 0,
    nextEligibleAt: Number.isFinite(next) ? new Date(next).toISOString() : null,
    policy,
  }
}

function parseArgs(argv) {
  const args = { json: false, session: '', now: Date.now(), help: false }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '--json') args.json = true
    else if (a === '--help' || a === '-h') args.help = true
    else if (a === '--session') args.session = String(argv[++i] || '')
    else if (a.startsWith('--session=')) args.session = a.slice('--session='.length)
    else if (a === '--now') args.now = Number(argv[++i])
    else if (a.startsWith('--now=')) args.now = Number(a.slice('--now='.length))
    else throw new Error('unknown arg: ' + a)
  }
  if (!Number.isFinite(args.now)) args.now = Date.now()
  return args
}

function main(argv) {
  let args
  try {
    args = parseArgs(argv)
  } catch (e) {
    process.stderr.write(String(e.message) + '\n')
    return 2
  }
  if (args.help) {
    process.stdout.write('usage: node status.cjs [--session <id>] [--json] [--now <epoch_ms>]\n')
    return 0
  }

  const file = statusFilePath()
  const { exists, status, error } = readStatus(file)
  const policy = policyOf(status.policy)
  const now = args.now

  const allPayloads = {}
  for (const [sid, rec] of Object.entries(status.sessions)) {
    allPayloads[sid] = payloadFor(sid, rec, policy, now)
  }
  const selected = args.session
    ? (allPayloads[args.session] || payloadFor(args.session, null, policy, now))
    : null

  const output = {
    file,
    exists,
    error,
    schema: status.schema,
    updated_at: status.updated_at,
    policy,
    sessionCount: Object.keys(allPayloads).length,
    ...(args.session
      ? { session: selected }
      : { sessions: allPayloads }),
  }
  if (args.json) {
    process.stdout.write(JSON.stringify(output, null, 2) + '\n')
    return 0
  }

  const lines = []
  lines.push('APCA 注入节律状态（只读，不含记忆内容）')
  lines.push(`file: ${file}${exists ? '' : '（不存在，尚未注入过）'}${error ? ` [${error}]` : ''}`)
  lines.push(`schema: ${status.schema}  updated_at: ${status.updated_at || '-'}`)
  lines.push(`policy: 白天 ${policy.dayStartHour}-${policy.dayEndHour} 点, dayFirstInput=${policy.dayFirstInput}, `
    + `minInterval=${(policy.injectMinIntervalMs / 3600000).toFixed(2)}h, `
    + `maxPerDay=${policy.maxPerDay === null ? '不限' : policy.maxPerDay}, injectEnabled=${policy.injectEnabled}`)
  const dump = (sid, p) => {
    lines.push(`- ${sid}: count=${p.count} last=${p.lastInjectedAt || '-'} day=${p.lastInjectedDay || '-'} next=${p.nextEligibleAt || '-'}`)
  }
  if (args.session) {
    dump(selected.sessionId, selected)
  } else {
    const sids = Object.keys(allPayloads).sort()
    lines.push(`sessions: ${sids.length}`)
    for (const sid of sids) dump(sid, allPayloads[sid])
  }
  process.stdout.write(lines.join('\n') + '\n')
  return 0
}

process.exitCode = main(process.argv.slice(2))
