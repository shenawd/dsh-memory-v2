// dsh-memory-v2 self-test: load the Host plugin with a fake ctx (NO DSH install), call every tool
// against a throw-away stateDir, then dispose the worker and remove the temp state.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { apply, name } from '../index.js'

const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mv2_plugin_selftest_'))
const tools = new Map()
const cleanups = []
const ctx = {
  tools: { register(def) { tools.set(def.name, def); return () => tools.delete(def.name) } },
  effect(fn) { const dispose = fn(); if (typeof dispose === 'function') cleanups.push(dispose) },
}
apply(ctx, { stateDir, testMode: true, requestTimeoutMs: 20000 })

const call = async (n, args = {}) => {
  const t = tools.get(n)
  if (!t) throw new Error('tool missing: ' + n)
  const v = await t.execute(args)
  return v
}
function assert(cond, msg) { if (!cond) throw new Error('ASSERT: ' + msg) }
let failed = false
try {
  assert(name === 'dsh-memory-v2', 'name')
  assert(tools.size === 8, 'expected 8 tools, got ' + tools.size + ': ' + [...tools.keys()].join(','))

  let h = await call('memory_v2_health')
  assert(h.ok && h.cold_start.confirmed === false && h.store.items === 0, 'fresh health/cold start: ' + JSON.stringify(h).slice(0, 300))

  let r = await call('memory_v2_recall', { query: '你好' })
  assert(r.ok && r.degraded === true && r.reason === 'cold_start_unconfirmed' && Array.isArray(r.hits) && r.hits.length === 0, 'unconfirmed recall should degrade: ' + JSON.stringify(r).slice(0, 300))

  let bad = await call('memory_v2_confirm_start', { by: '路人甲' })
  assert(bad.ok === false && bad.error && bad.error.type === 'PermissionError', 'wrong confirmer must fail: ' + JSON.stringify(bad).slice(0, 300))

  let c = await call('memory_v2_confirm_start', { by: '主人' })
  assert(c.ok && c.confirmed === true && c.plugins && c.plugins.store === 'active', 'confirm: ' + JSON.stringify(c).slice(0, 300))

  let rp = await call('memory_v2_recover_plugins')
  assert(rp.ok && JSON.stringify(rp.recovered) === JSON.stringify(['recall', 'consolidate', 'embedding']), 'recover order: ' + JSON.stringify(rp).slice(0, 300))

  let m = await call('memory_v2_remember', {
    text: 'Synthetic self-test note: warm oat milk, no sugar.', kind: 'preference', title: 'Synthetic oat milk note', tags: ['selftest', 'drink'],
    importance: 0.7, item_id: 'plugin-test-milk-001',
  })
  assert(m.ok && m.item && m.item.id === 'plugin-test-milk-001', 'remember: ' + JSON.stringify(m).slice(0, 300))

  r = await call('memory_v2_recall', { query: 'oat milk', top_k: 3 })
  assert(r.ok && r.degraded === false && r.hits.length >= 1 && r.hits[0].id === 'plugin-test-milk-001' && r.hits[0].title === 'Synthetic oat milk note' && r.total_tokens > 0, 'recall hit: ' + JSON.stringify(r).slice(0, 500))

  let o = await call('memory_v2_observe_session', { session_id: 'plugin-s-168k', context_tokens: 168000 })
  assert(o.ok && o.action === 'archive_and_rotate' && o.archived === true && o.auto_continue === false && o.next_session_id === 'plugin-s-168k-r1', 'observe 168k: ' + JSON.stringify(o).slice(0, 400))

  let sh = await call('memory_v2_shrink_for_reinjection', { messages: [
    { role: 'user', content: 'old'.repeat(1000) },
    { role: 'tool', content: 'TOOLMARK-OLD-1234567890 ' + 'T'.repeat(4000) },
    { role: 'assistant', content: 'recent answer' },
    { role: 'user', content: 'latest question' },
  ], keep_last: 2, keep_recent_tool_chars: 100 })
  assert(sh.ok && sh.count === 4 && !JSON.stringify(sh.messages[1]).includes('TOOLMARK-OLD-1234567890') && sh.messages[3].content === 'latest question', 'shrink: ' + JSON.stringify(sh).slice(0, 400))

  let cp = await call('memory_v2_compact', { time_budget_ms: 1500 })
  assert(cp.ok && cp.status === 'done', 'compact: ' + JSON.stringify(cp).slice(0, 400))

  h = await call('memory_v2_health')
  assert(h.ok && h.store.items >= 1 && h.store.malformed_lines === 0, 'health after: ' + JSON.stringify(h).slice(0, 300))

  console.log('SELFTEST OK · tools=' + tools.size + ' · items=' + h.store.items + ' · temp state cleaned')
} catch (e) {
  failed = true
  console.error('SELFTEST FAIL:', e && e.stack ? e.stack : e)
} finally {
  for (const d of cleanups) { try { await d() } catch { /* ignore */ } }
  await new Promise((resolve) => setTimeout(resolve, 300))
  try { fs.rmSync(stateDir, { recursive: true, force: true }) } catch { /* ignore */ }
}
process.exit(failed ? 1 : 0)
