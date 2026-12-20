# dsh-memory-v2 · technical detail

Host-only DSH bundle: Node registers tools and manages a persistent Python worker; the worker owns one `MemoryEngine` boot and talks JSON-lines over stdio. No UI page, no network, no auto-confirm, no automatic plugin recovery, and no reads/writes of any older memory system.

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `stateDir` | `$DSH_HOME/memory-v2`, else `~/.dsh/memory-v2` | Dedicated state directory. |
| `pythonPath` | `null` | Optional interpreter. Unset resolves `DSH_MEMORY_V2_PYTHON`, then the DSH runtime Python next to the Node runtime, then `python`/`python3` on `PATH`. |
| `workerScript` | package's `memory_v2_worker.py` | Worker entrypoint. |
| `testMode` | `false` | Engine test mode. |
| `gateWaitMs` | `50` | Engine heavy-gate wait; also the default remember lock wait. |
| `requestTimeoutMs` | `15000` | Worker request timeout in milliseconds. A timed-out worker is killed; the next request starts a fresh boot. |

State directory files: `index.jsonl` (pointer rows, no body text), `bodies.jsonl` (body text), `schema.json` (state format version; fail-closed on corruption/future version), `coldstart.json`, `sessions.json` (main table capped at 4096), `sessions_archive.jsonl` (older archived records moved here; their ids stay blocked from `auto_continue`), `quarantine.jsonl` (malformed source lines kept base64), and transient `*.lock`, `*.tmp*`, `*.prev`, `supersede.journal.json` files. State is never stored inside this package.

## Cold start and confirmation

1. Loading tools, `health`, or starting a worker never confirms the engine. A new worker starts `confirmed=false`; `recall` returns degraded `cold_start_unconfirmed`, other active operations wait/recover or fail closed, and `observe_session` returns `hold`.
2. Call `memory_v2_confirm_start` **only after the user explicitly says to start**. The `by` value must equal the fixed literal **`主人`** (Chinese for “owner”). This is a public confirmation protocol token and a usage/social gate — **not authentication, an identity check, or a security boundary**. It is not an account name or personal data.
3. After confirmation, call `memory_v2_recover_plugins` to activate `recall → consolidate → embedding` in order; recovery is not automatic.
4. Any worker restart is a new boot: confirmation is intentionally not inherited.
5. The engine write lock is a single non-reentrant lock object per engine. Do not call the same engine's `remember` concurrently from multiple threads; serialize writers. Use `write_wait_ms` for a longer wait.

## Tools

| Tool | Role |
|---|---|
| `memory_v2_health` | Read-only snapshot (cold start/plugins/store/circuit/write lock/session gate/counters). Safe before confirmation. |
| `memory_v2_confirm_start` | Explicit cold-start confirmation; activates the store. `by` must equal the fixed confirmation token. |
| `memory_v2_recover_plugins` | Recover deferred plugins in order. |
| `memory_v2_remember` | Add a memory. `text` required; `who` defaults to `memory-v2`; `home` defaults to `default`; walk the cold-start gate and write lock. A superseding write marks old rows rather than deleting them. |
| `memory_v2_recall` | Budgeted lexical retrieval. Defaults: 200 candidates, 1500 tokens, 500 ms, top_k 3 (clamped 1..5). Returns hits, `degraded`/`reason`, `spent`, `total_tokens`, `confidence_hint`, `abstain_suggested`. |
| `memory_v2_observe_session` | Warn at 80k / archive at 120k tokens (or hard log bytes). Before confirmation/recovery returns `hold`; once ready, archive sets `auto_continue=false` and gives a next session id. |
| `memory_v2_compact` | Retire exact-duplicate active bodies by SHA-256, keep the earliest; skip records with missing bodies. Degrades on timeout; compact timeouts are counted separately. |
| `memory_v2_shrink_for_reinjection` | Pure message shrinker. Recent `keep_last` messages stay intact; old tool/reasoning blocks become non-content placeholders; old long text keeps a bounded prefix; idempotent. |

`degraded=true` can mean `budget_tokens`, `budget_candidates`, `cold_start_unconfirmed`, `plugin_deferred`, `timeout`, `circuit_open`, `duplicate_turn`, or `empty_query`. `abstain_suggested` / `confidence_hint` are heuristics, not a semantic abstention guarantee.

## Worker protocol

`python memory_v2_worker.py --state-dir <dir> [--test-mode] [--gate-wait-ms N]`

stdin: `{"id":1,"method":"health","params":{}}` → stdout: `{"id":1,"ok":true,"result":{...}}` (errors use `ok:false` with type/message). Methods: `health`, `confirm_start`, `recover_plugins`, `remember`, `recall`, `observe_session`, `compact`, `shrink_for_reinjection`, `shutdown`. Node's `lib/worker_client.js` starts the worker lazily and restarts it after a timeout/crash. The `shutdown` path flushes storage and session state; a failure is reported explicitly rather than silently acknowledged.

## Known limits and boundaries

- No true semantic `abstain`, verifier, or `needs_user_confirm`: an unanswerable/wrong-premise question can get a confident-looking related memory. Signals are hints only.
- In the small synthetic 32-question evaluation set all 32 new-side recalls under the default budget were `degraded` (29 `budget_tokens`, 3 `budget_candidates`); semantic review counted 27/32 answerable from both top-5 lists and 26/32 directly from top-1. Known misses include a candidate-cutoff truncation, two queries missed on both sides, and a hit that does not answer the question.
- Lexical retrieval only; no embedding model (`embedding` is a placeholder). Old-system proxy timing was a mechanical local index/keyword check, not an official model-answer benchmark; the new p50 (~11.8 ms) was about 10× that mechanical proxy (~1.2 ms). Do not present that as production answer latency.
- Scale guidance (measured on one desktop with synthetic data, not an SLA): ≤30k records daily; >50k manual decision; >100k not recommended for a single store. Recall p50 ~8–9 ms and single-write p50 ~1.5–1.9 ms across 1k–100k. Correction/archive rewrites the full index (~1.0–1.3 s at 50k, ~2.7 s at 100k) and holds the write lock. Reopen is linear (~4 s at 50k, ~9 s at 100k; adjust the 15 s worker timeout or shard). RSS is roughly 10 MB per 1000 records.
- Concurrency: single-writer foundation. Suggested ≤8 writer processes, ≤16 total processes, ≤4 archive-heavy observe storms. Reads can proceed while writers hold the lock, but compact/other heavy operations may return `busy`. Batch sizes: ≤500 under 100k records, ≤200 at 100k+.
- Deferred durability: under lock contention `observe` can return `persist_deferred=true` after 0.5 s, apply the decision in memory, and retry at the ~5 s batching interval. A hard kill before a successful retry can lose that last decision from disk; callers must act on `auto_continue=false` immediately. Graceful shutdown retries persistence with longer waits and reports an explicit error if still unsuccessful. Main `sessions.json` is bounded to 4096 rows; older archived rows spill to append-only `sessions_archive.jsonl`, and their ids remain blocked from auto-continue.
- `schema.json` corruption or a newer schema fails closed. There is no automatic migration/export/doctor tool yet; back up the state directory.
- No UI, HTTP API, multi-user ACL, encryption at rest, or automatic migration from older systems. Not a security-certified product.

## Verification

From the package root, with Node.js and Python available:

```text
npm test
python examples/synthetic_demo.py
```

Both use clearly synthetic data and a system-temporary state directory that is cleaned after the run. The Node self-test covers the tool registration and cold-start protocol; the Python demo covers engine remember/recall/observe on synthetic records.
