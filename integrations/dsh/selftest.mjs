import assert from 'node:assert/strict'
import { apply, buildBlock } from './index.js'

const handlers = new Map()
const ctx = {
  on(name, fn) {
    handlers.set(name, fn)
    return () => handlers.delete(name)
  },
}

let calls = 0
apply(ctx, {
  runner: () => {
    calls += 1
    return '[记忆之海·最近活动]\n- 12-06 测试条目（abc123）\n（共 1 条；细节用 memory_search / memory_fetch）'
  },
})

const preStep = handlers.get('agent/pre-step')
assert.ok(preStep, 'pre-step listener registered')

const sessionA = {}
const run = (step, session = sessionA) => preStep(
  { agent: { session }, step, signal: { aborted: false } },
  async () => ({ kind: 'accept', messages: [] }),
)

const first = await run(1)
assert.equal(first.messages.length, 1)
assert.equal(first.messages[0].role, 'user')
assert.equal(first.messages[0].source.kind, 'apca-memory')
assert.match(first.messages[0].content[0].text, /最近活动/)

const again = await run(1)
assert.equal(again.messages.length, 0, 'same session must not inject twice')

const other = await run(1, {})
assert.equal(other.messages.length, 1, 'new session injects once')

const step2 = await run(2, {})
assert.equal(step2.messages.length, 0, 'only step 1 injects')

const rejected = await preStep(
  { agent: { session: {} }, step: 1, signal: { aborted: false } },
  async () => ({ kind: 'reject', messages: [] }),
)
assert.equal(rejected.messages.length, 0, 'reject decision untouched')

assert.equal(buildBlock({ runner: () => '' }), '')
assert.equal(buildBlock({ runner: () => { throw new Error('boom') } }), '', 'fail-open')

if (process.env.APCA_SMOKE_ROOT) {
  const real = buildBlock({
    root: process.env.APCA_SMOKE_ROOT,
    python: process.env.APCA_SMOKE_PYTHON,
    appRoot: process.env.APCA_SMOKE_APP,
    days: 60,
  })
  assert.match(real, /最近活动/, 'real DB spawn path')
  console.log('SMOKE OK', real.split('\n').length, 'lines')
}

console.log('SELFTEST OK', { calls })
