// dsh-memory-v2 · DSH Host-only plugin shell for memory_v2 (public package).
//
// The engine stays in Python (`memory_v2/`). A persistent worker (memory_v2_worker.py) owns one
// MemoryEngine boot and speaks JSON-lines over stdio; one Node-side tool layer exposes the
// engine's public methods. No auto-confirm, no auto plugin recovery, no reads/writes of other
// memory stores, no network, no UI page.
import path from 'node:path'
import os from 'node:os'
import { fileURLToPath } from 'node:url'
import { WorkerClient } from './lib/worker_client.js'

const PKG_ROOT = path.dirname(fileURLToPath(import.meta.url))

export const name = 'dsh-memory-v2'
export const inject = ['tools']

function _defaultStateDir() {
  const dshHome = process.env.DSH_HOME || path.join(os.homedir(), '.dsh')
  return path.join(dshHome, 'memory-v2')
}

export const DEFAULT_CONFIG = {
  // Separate from other memory stores. Override in the plugin row's config when needed.
  stateDir: _defaultStateDir(),
  // Default is null: DSH_MEMORY_V2_PYTHON/config > DSH runtime sibling Python > PATH python/python3.
  pythonPath: process.env.DSH_MEMORY_V2_PYTHON || null,
  workerScript: path.join(PKG_ROOT, 'memory_v2_worker.py'),
  testMode: false,
  gateWaitMs: 50,
  requestTimeoutMs: 15000,
}

const OK_OUTPUT = {
  schema: { type: 'object', additionalProperties: true, properties: { ok: { type: 'boolean' } }, required: ['ok'] },
}

function _short(value, max = 12000) {
  let s
  try { s = JSON.stringify(value, null, 2) } catch { s = String(value) }
  return s.length > max ? s.slice(0, max) + `\n…[truncated ${s.length - max} chars; full result is in structured output]` : s
}

const RENDERERS = {
  health: (v) => {
    if (!v || !v.ok) return 'memory_v2_health error: ' + _short(v, 1200)
    const st = v.store || {}
    return [
      `memory_v2 health: version=${v.version || '?'}, state_dir=${v.state_dir || '?'}, test_mode=${v.test_mode}`,
      `cold_start: confirmed=${v.cold_start?.confirmed}, plugins=${JSON.stringify(v.cold_start?.plugins || {})}`,
      `store: items=${st.items}, active=${st.active}, bodies=${st.bodies}, malformed_lines=${st.malformed_lines}`,
      `circuit: ${v.circuit?.state} (failures=${v.circuit?.failures}), write_lock=${v.write_lock ? 'held' : 'none'}`,
      `counters: ${JSON.stringify(v.counters || {})}`,
    ].join('\n')
  },
  recall: (v) => {
    if (!v || !v.ok) return 'memory_v2_recall error: ' + _short(v, 1600)
    // fix ：引擎/worker 早已产出 confidence_hint/abstain_suggested/missing_body，
    // 但格式化器原先不展示 → 模型消费者永远看不到（ 置信度提示形同虚设）。
    const hint = v.confidence_hint ?? 'null'
    const abstain = v.abstain_suggested ? '，⚠️建议拒答（低置信/无命中）' : ''
    const lines = [`memory_v2 recall: hits=${(v.hits || []).length}, total_tokens=${v.total_tokens ?? '?'}, degraded=${v.degraded}, reason=${v.reason ?? 'null'}, top_k=${v.top_k ?? '?'}, confidence=${hint}${abstain}`]
    ;(v.hits || []).forEach((h, i) => lines.push(`  ${i + 1}. [${h.id}] score=${h.score ?? '?'} kind=${h.kind ?? '?'} tokens=${h.tokens ?? '?'}${h.missing_body ? ' ⚠️missing_body' : ''} title=${h.title || '(no title)'}\n     ${String(h.text ?? '').slice(0, 240).replace(/\n/g, ' ')}`))
    if (v.spent) lines.push(`  spent: ${JSON.stringify(v.spent)}`)
    return lines.join('\n')
  },
  remember: (v) => v && v.ok ? `memory_v2 remembered ${v.item?.id} (title=${v.item?.title || ''}, kind=${v.item?.kind})` : 'memory_v2_remember error: ' + _short(v, 1600),
  confirm_start: (v) => v && v.ok ? `confirmed=${v.confirmed} by=${v.confirmed_by ?? '?'} plugins=${JSON.stringify(v.plugins || {})}` : 'memory_v2_confirm_start error: ' + _short(v, 1600),
  recover_plugins: (v) => v && v.ok ? `recovered: ${JSON.stringify(v.recovered || [])}` : 'memory_v2_recover_plugins error: ' + _short(v, 1600),
  observe_session: (v) => v && v.ok ? `action=${v.action} reason=${v.reason ?? 'null'} auto_continue=${v.auto_continue} archived=${v.archived} next_session_id=${v.next_session_id ?? 'null'} cold_start_blocked=${v.cold_start_blocked ?? false}` : 'memory_v2_observe_session error: ' + _short(v, 1600),
  compact: (v) => v && v.ok ? `compact status=${v.status} degraded=${v.degraded} reason=${v.reason ?? 'null'} result=${_short(v.result, 1200)}` : 'memory_v2_compact error: ' + _short(v, 1600),
  shrink_for_reinjection: (v) => v && v.ok ? `shrunk messages: ${v.count}` : 'memory_v2_shrink_for_reinjection error: ' + _short(v, 1600),
}

export function apply(ctx, config) {
  const cfg = { ...DEFAULT_CONFIG, ...(config || {}) }
  cfg.stateDir = path.resolve(String(cfg.stateDir))
  cfg.workerScript = path.resolve(String(cfg.workerScript || path.join(PKG_ROOT, 'memory_v2_worker.py')))
  const client = new WorkerClient(cfg)

  async function call(method, params, timeout) {
    try {
      const result = await client.request(method, params, timeout)
      if (result && typeof result === 'object' && !Array.isArray(result)) return { ok: true, ...result }
      return { ok: true, result }
    } catch (e) {
      return { ok: false, error: { type: e?.name || 'Error', message: String(e?.message || e), worker_stderr: client.stderrTail ? client.stderrTail.slice(-1200) : undefined } }
    }
  }

  function reg(key, def) {
    try {
      const fn = ctx.tools.register({
        name: def.name,
        description: def.description,
        parameters: def.parameters,
        output: { ...OK_OUTPUT, render: (_args, value) => [{ type: 'text', text: (RENDERERS[key] || _short)(value) }] },
        execute: async (args) => def.execute(args || {}),
      })
      return fn
    } catch (e) {
      console.warn('[dsh-memory-v2] register ' + def.name + ' failed: ' + (e?.message || e))
      return null
    }
  }

  const disposers = []
  disposers.push(reg('health', {
    name: 'memory_v2_health',
    description: 'memory_v2 只读健康快照：冷启动确认/插件状态、store 计数、熔断器、写锁、会话闸、计数。不触发检索、不占重闸，冷启动未确认时也可调用。',
    parameters: { type: 'object', properties: {}, additionalProperties: false },
    execute: () => call('health', {}),
  }))
  disposers.push(reg('confirm_start', {
    name: 'memory_v2_confirm_start',
    description: '冷启动确认：仅在用户明确说“确认/开始”后调用；by 必须精确等于固定确认字面量「主人」（协议约定，不是身份认证/权限边界），否则引擎返回 PermissionError。确认只激活 store；recall/consolidate/embedding 仍需逐项恢复。不要自行确认。',
    parameters: { type: 'object', properties: { by: { type: 'string', default: '主人', description: '固定确认字面量 主人（不是身份认证）；必须精确匹配。' } }, additionalProperties: false },
    execute: (a) => call('confirm_start', { by: a.by ?? '主人' }),
  }))
  disposers.push(reg('recover_plugins', {
    name: 'memory_v2_recover_plugins',
    description: '用户确认后，按顺序恢复延迟插件 recall → consolidate → embedding（恢复 recall 时预热检索索引）；返回恢复顺序。未确认或未确认调用会报错；不会自动恢复。',
    parameters: { type: 'object', properties: {}, additionalProperties: false },
    execute: () => call('recover_plugins', {}),
  }))
  disposers.push(reg('remember', {
    name: 'memory_v2_remember',
    description: '写入一条记忆：正文 text 必填；会走冷启动门与写锁（默认 write_wait_ms 走引擎的 gate_wait_ms=50ms，冲突可能返回 LockTimeout）。返回新建 item 的 id/标题等。',
    parameters: {
      type: 'object',
      properties: {
        text: { type: 'string', description: '记忆正文（必填，非空）' },
        kind: { type: 'string', enum: ['fact', 'experience', 'rule', 'preference', 'episode', 'reasoning'], description: '类型，默认 fact' },
        title: { type: 'string', description: '标题（短标题）；省略由引擎从左取' },
        tags: { type: 'array', items: { type: 'string' }, description: '标签' },
        importance: { type: 'number', description: '0..1，默认 0.5' },
        confidence: { type: 'number', description: '0..1，默认 0.8' },
        retention: { type: 'string', enum: ['permanent', 'long', 'normal'], description: '保留策略，默认 normal' },
        supersedes: { type: 'array', items: { type: 'string' }, description: '被这条取代的旧 id 列表（旧条标 superseded，不删）' },
        item_id: { type: 'string', description: '显式 id（重名会报错）' },
        home: { type: 'string', description: '正文家命名空间，默认 default' },
        who: { type: 'string', description: '来源人，默认 memory-v2' },
        write_wait_ms: { type: 'number', description: '写锁等待毫秒；省略=引擎配置 gateWaitMs' },
      },
      required: ['text'], additionalProperties: false,
    },
    execute: (a) => call('remember', a),
  }))
  disposers.push(reg('recall', {
    name: 'memory_v2_recall',
    description: '检索记忆：返回 hits（id/title/text/score/ts/kind/tags/tokens/truncated/missing_body/title_overlap）、degraded/reason、spent、total_tokens、confidence_hint/abstain_suggested（低置信或无命中时 abstain_suggested=true，应拒答而不是硬答）。默认 RecallBudget（200候选/1500token/500ms，top_k=3）；top_k 可显式传 1..5。冷启动未确认会返回 degraded=true、reason=cold_start_unconfirmed、hits=[]；不抛错。',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: '查询文本（必填）' },
        top_k: { type: 'integer', minimum: 1, maximum: 5, description: '最多返回几条，默认 3（引擎上限 5）' },
        turn_id: { type: 'string', description: '同轮去重 id（可选）；同 turn 30s 内重复会 duplicate_turn 缓存' },
        session_id: { type: 'string', description: '会话 id，默认 default' },
        request_id: { type: 'string', description: '可选 request id' },
        budget: {
          type: 'object', additionalProperties: false,
          properties: {
            max_candidates: { type: 'integer', minimum: 1, maximum: 512 },
            max_tokens: { type: 'integer', minimum: 1, maximum: 3000 },
            time_budget_ms: { type: 'number', minimum: 1, maximum: 1500 },
            top_k: { type: 'integer', minimum: 1, maximum: 5 },
            wait_ms: { type: 'number', minimum: 0 },
          },
          description: '可选 RecallBudget 覆盖（超出硬顶会被引擎钳制并记 degraded）',
        },
      },
      required: ['query'], additionalProperties: false,
    },
    execute: (a) => call('recall', a),
  }))
  disposers.push(reg('observe_session', {
    name: 'memory_v2_observe_session',
    description: '观察会话体量并返回会话闸决策：默认 80k warn / 120k archive_and_rotate；auto_continue=false 时旧会话不得自动续跑。未确认或 recall 未恢复时对外一律 hold（cold_start_blocked）；确认+recall active 后 ≥120k 返回 archive_and_rotate 与 next_session_id。',
    parameters: {
      type: 'object',
      properties: {
        session_id: { type: 'string' }, context_tokens: { type: 'integer', minimum: 0 },
        log_bytes: { type: 'integer', minimum: 0, description: '可选会话日志字节' },
      },
      required: ['session_id', 'context_tokens'], additionalProperties: false,
    },
    execute: (a) => call('observe_session', a),
  }))
  disposers.push(reg('compact', {
    name: 'memory_v2_compact',
    description: '重活 compact：按正文 sha256 完全相同的 active 条目去重（保留最早一条，其余标 retired 不删）；会先 sync。需已确认（冷启动期返回 degraded cold_start_unconfirmed）；超时/熔断返回 degraded，不抛出。',
    parameters: { type: 'object', properties: { time_budget_ms: { type: 'number', minimum: 1, description: '预算毫秒，默认 1500' } }, additionalProperties: false },
    execute: (a) => call('compact', a),
  }))
  disposers.push(reg('shrink_for_reinjection', {
    name: 'memory_v2_shrink_for_reinjection',
    description: '纯函数（不改传入消息/不写 state）：把 messages 列表重注入前瘦身。最近 keep_last 条原样保留；更旧的 tool/thinking 块压成不含原文的占位符；旧普通长消息保留 ≤800 字前缀；旧 tool-call 保留 name、过长 arguments 才压；幂等。支持 content 为 str 或 blocks 列表。',
    parameters: {
      type: 'object',
      properties: {
        messages: { type: 'array', items: { type: 'object' }, description: '消息对象列表（content 可为字符串或 blocks 列表）' },
        keep_last: { type: 'integer', minimum: 0, default: 4 },
        keep_recent_tool_chars: { type: 'integer', minimum: 0, default: 800 },
        old_tool_placeholder_chars: { type: 'integer', minimum: 0, default: 120 },
      },
      required: ['messages'], additionalProperties: false,
    },
    execute: (a) => call('shrink_for_reinjection', a),
  }))

  ctx.effect?.(() => () => {
    try { client.dispose() } catch { /* ignore */ }
    for (const d of disposers) { try { if (typeof d === 'function') d() } catch { /* ignore */ } }
  })
}
