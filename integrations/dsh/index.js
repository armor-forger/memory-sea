// APCA 记忆之海 · 会话首步注入
//
// 机制：挂 agent/pre-step，先让下游决策（next），在进入步骤且 step===1 时，
// 追加一条带 source 的 user 消息。只追加、不改系统提示；同一 session 只贴一次；
// 取数失败（超时/库不可用/无内容）就不贴，绝不阻塞对话。
//
// 取数：spawn `python -m engine.sea_inject ...`，只读、输出即块文本。
// 依赖：仅 node 内置模块，避免插件安装位置导致解析不到 DSH 内部包。

import { spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'

const SOURCE_KIND = 'apca-memory'
const seenSessions = new WeakSet()

const DEFAULTS = {
  root: '',
  python: 'python',
  appRoot: '',
  caller: 'owner',
  scopes: 'private',
  levels: 'fact',
  channels: '',
  days: 7,
  timeoutMs: 2500,
  enabled: true,
  runner: null,
}

export function apply(ctx, config = {}) {
  const cfg = { ...DEFAULTS, ...config }
  if (!cfg.enabled) return
  if (!cfg.root && typeof cfg.runner !== 'function') return

  ctx.on('agent/pre-step', async ({ agent, step, signal }, next) => {
    const decision = await next()
    if (decision.kind === 'reject' || signal?.aborted) return decision
    if (step !== 1) return decision

    const session = agent.session
    if (seenSessions.has(session)) return decision
    seenSessions.add(session)

    const block = buildBlock(cfg)
    if (!block) return decision
    return { ...decision, messages: [...decision.messages, messageFor(block)] }
  }, { prepend: true })
}

export function buildBlock(input = {}) {
  const cfg = { ...DEFAULTS, ...input }
  try {
    if (typeof cfg.runner === 'function') {
      return String(cfg.runner() ?? '').trim()
    }
    if (!cfg.root || !cfg.python) return ''
    const args = [
      '-m', 'engine.sea_inject',
      '--root', cfg.root,
      '--caller', cfg.caller,
      '--scopes', cfg.scopes,
      '--levels', cfg.levels,
      '--channels', cfg.channels,
      '--days', String(cfg.days),
      '--format', 'text',
    ]
    const r = spawnSync(cfg.python, args, {
      cwd: cfg.appRoot || undefined,
      encoding: 'utf8',
      timeout: cfg.timeoutMs,
      windowsHide: true,
      maxBuffer: 64 * 1024,
    })
    if (r.error || r.status !== 0) return ''
    return String(r.stdout || '').trim()
  } catch {
    return ''
  }
}

export function messageFor(text) {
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
