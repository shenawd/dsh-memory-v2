// dsh-memory-v2 · persistent Python worker client (JSON-lines over stdio).
// One worker process = one MemoryEngine boot (ColdStartGate starts unconfirmed).
import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { createInterface } from 'node:readline'
import path from 'node:path'

export class WorkerClient {
  constructor(cfg) {
    this.cfg = cfg
    this.child = null
    this.rl = null
    this.pending = new Map()
    this.nextId = 1
    this.stderrTail = ''
    this.disposed = false
    this._disposePromise = null
  }

  _python() {
    const preferred = this.cfg.pythonPath
    if (preferred && existsSync(preferred)) return preferred
    // 无显式配置时：优先用 DSH 运行时自带的 Python（与当前 node.exe 同级 dependencies 下），
    // 这样不写死开发机用户名路径，也能在本机/同安装目录立即可用；再退回 PATH。
    try {
      const runtimePy = path.resolve(path.dirname(process.execPath), '..', '..', 'python',
        process.platform === 'win32' ? 'python.exe' : 'python3')
      if (existsSync(runtimePy)) return runtimePy
    } catch { /* ignore */ }
    return process.platform === 'win32' ? 'python' : 'python3'
  }

  ensure() {
    if (this.child && this.child.exitCode === null && !this.child.killed) return this.child
    if (this.disposed) throw new Error('worker client disposed')
    const args = ['-u', '-X', 'utf8', this.cfg.workerScript, '--state-dir', this.cfg.stateDir]
    if (this.cfg.testMode) args.push('--test-mode')
    if (this.cfg.gateWaitMs != null) args.push('--gate-wait-ms', String(this.cfg.gateWaitMs))
    const child = spawn(this._python(), args, {
      windowsHide: true,
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { ...process.env, PYTHONIOENCODING: 'utf-8', PYTHONUTF8: '1' },
    })
    this.child = child
    this.stderrTail = ''
    child.stderr.on('data', (b) => { this.stderrTail = (this.stderrTail + b.toString('utf8')).slice(-6000) })
    child.stdin.on('error', () => { /* worker exited; pending calls get the exit error below */ })
    this.rl = createInterface({ input: child.stdout })
    this.rl.on('line', (line) => {
      let msg
      try { msg = JSON.parse(line) } catch { return }
      const id = msg && msg.id
      const p = this.pending.get(id)
      if (!p) return
      this.pending.delete(id)
      clearTimeout(p.timer)
      if (msg.ok) p.resolve(msg.result)
      else {
        const err = new Error((msg.error && msg.error.message) || 'worker error')
        err.name = (msg.error && msg.error.type) || 'WorkerError'
        err.workerError = msg.error || null
        p.reject(err)
      }
    })
    child.on('error', (e) => { this._failAll(new Error('python worker failed to start: ' + (e && e.message ? e.message : String(e)))) })
    child.on('exit', (code, signal) => {
      if (this.child === child) this.child = null
      const tail = this.stderrTail ? (' · stderr: ' + this.stderrTail.slice(-800)) : ''
      // fix 修复：只拒绝属于这个已退出 worker 的待决请求；旧 worker 延迟触发的 exit
      // 不能误杀新 worker 的在途请求（killOnTimeout 之后立即重起的场景）。
      this._failAll(new Error(`python worker exited (code=${code}, signal=${signal})${tail}`), child)
    })
    return child
  }

  _failAll(err, child) {
    for (const [id, p] of this.pending) {
      if (child !== undefined && p.child !== child) continue
      clearTimeout(p.timer)
      this.pending.delete(id)
      p.reject(err)
    }
  }

  request(method, params = {}, timeoutMs) {
    const child = this.ensure()
    const id = this.nextId++
    const ms = Number(timeoutMs || this.cfg.requestTimeoutMs || 15000)
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        const err = new Error(`worker request timed out after ${ms}ms: ${method}`)
        err.name = 'WorkerTimeout'
        // fix 修复：原先超时只弃 promise、不处理 worker —— 一条卡死/慢请求会让单线程
        // worker 永久堵住后续所有请求。默认超时即杀 worker（killOnTimeout !== false），
        // 下一个请求自动重起新 boot（与现有崩溃重起语义一致：不继承冷启动确认）。
        // maintenance ：复合条件先读成具名局部常量再判（某些编译上下文里内联条件会异常不求值，
        // 导致超时后硬挂 worker 没被杀、后续请求全被毒化）；语义等价。
        const killEnabled = this.cfg.killOnTimeout !== false
        const isCurrent = this.child === child
        const stillRunning = child.exitCode === null
        if (killEnabled && isCurrent && stillRunning) {
          // 同步置空：否则紧随的下一个请求会挂到正在死亡的 worker 上被 exit 拒绝
          this.child = null
          try { child.kill() } catch { /* ignore */ }
        }
        reject(err)
      }, ms)
      this.pending.set(id, { resolve, reject, timer, child })
      try {
        child.stdin.write(JSON.stringify({ id, method, params }) + '\n')
      } catch (e) {
        this.pending.delete(id)
        clearTimeout(timer)
        reject(e)
      }
    })
  }

  async dispose() {
    if (this._disposePromise) return this._disposePromise
    this._disposePromise = (async () => {
      this.disposed = true
      const child = this.child
      if (!child) return
      try { child.stdin.write(JSON.stringify({ id: 'shutdown', method: 'shutdown', params: {} }) + '\n') } catch { /* ignore */ }
      await new Promise((resolve) => {
        // ：shutdown 现在最多会做 3×10s 的 sessions.flush 持久化重试；800ms 就 kill
        // 会把优雅退出刚补上的落盘保护再掐掉，所以等足够长（正常无竞争时仍立即返回）。
        const timer = setTimeout(() => resolve(), 35000)
        child.once('exit', () => { clearTimeout(timer); resolve() })
      })
      try { if (child.exitCode === null) child.kill() } catch { /* ignore */ }
      this._failAll(new Error('worker client disposed'))
      this.child = null
      this.rl?.close?.()
    })()
    return this._disposePromise
  }
}
