# dsh-memory-v2

A **Host-only** long-term memory plugin for DSH. Node.js registers eight `memory_v2_*` tools; a Python subprocess owns the `MemoryEngine` and stores memories locally in crash-safe JSONL files. No UI page, no network calls, no telemetry, and no changes to any pre-existing memory store.

This is the public **0.1.0** source package. It is a small local-first engine, not a hosted service or a production-grade database. See [Limits and safety boundaries](#limits-and-safety-boundaries) before relying on it.

## Requirements

- DSH with Host tool / bundle-plugin support.
- Node.js 18+ (tested on Node 22/24).
- Python 3.10+ with standard library only (tested on 3.12/3.13). No pip packages are required.

The plugin intentionally has no npm dependencies and does not install anything.

## Install

Repository: <https://github.com/shenawd/dsh-memory-v2>

Install the plugin directory through DSH's bundle/plugin manager, or point the manager at the repository after it is published:

```text
plugin_manager(action="install_bundle", target="<path-to-this-package>")
```

The package also declares a DSH bundle patch (`cordis.patch.yml`) and exports `index.js`. After installation, the `memory_v2_*` tools are available in new sessions. The plugin has been exercised with a fake DSH context (see [Testing](#testing)); a live-host restart test should still be done on your DSH version.

## Configuration

The plugin reads defaults from the environment and accepts a plugin-row config object:

| Key | Default | Meaning |
|---|---|---|
| `stateDir` | `$DSH_HOME/memory-v2` or `~/.dsh/memory-v2` | Dedicated state directory. It is **not** any existing memory store and old data is never migrated automatically. |
| `pythonPath` | `null` | Optional explicit Python interpreter. If unset: `DSH_MEMORY_V2_PYTHON` → the DSH runtime Python next to the current Node runtime → `python`/`python3` on `PATH`. |
| `workerScript` | `<package>/memory_v2_worker.py` | Python worker entry point. |
| `testMode` | `false` | Passed to `MemoryEngine(test_mode=...)`; used by local tests. |
| `gateWaitMs` | `50` | Wait for the heavy gate / default write-lock wait. |
| `requestTimeoutMs` | `15000` | Per-request worker timeout in milliseconds. |

The worker is restarted lazily after a crash or timeout. **Every worker process is a new boot and starts unconfirmed**; confirmation is not inherited.

## What it does

- **Budgeted recall**: lexical candidates → scoring → top-k bodies under token/time budgets. The default budget is 200 candidates, 1500 tokens, 500 ms, top-k 3 (top-k is clamped to 1..5).
- **Crash-aware local store**: append-only JSONL bodies and pointer rows, schema gate, quarantine for malformed lines, UTF-8-tolerant loading, writer lock with lease/heartbeat/reclaim, revision journal for corrections, atomic rewrites with retries, and strict fail-closed handling for corrupt schema files.
- **Cold-start gate**: nothing is active until an explicit confirmation; plugins are recovered one at a time (`recall → consolidate → embedding`).
- **Session gate**: `observe_session` warns at 80k context tokens and archives/rotates at 120k (or the log-byte limit). Archived sessions have `auto_continue=false`. The main file is capped at 4096 session records; older archived records move to an append-only `sessions_archive.jsonl` and remain blocked from automatic continuation.
- **Corrections without destruction**: `supersedes` marks an old record `superseded` instead of deleting it; a small intent journal lets a restart finish an interrupted correction.
- **Context shrinking**: `shrink_for_reinjection` replaces old tool/reasoning content with traceable placeholders and truncates old long text; recent messages are preserved.
- **Two-process design**: Node registers tools; Python holds the engine. `lib/worker_client.js` speaks JSON-lines over stdio, kills a timed-out worker and starts a fresh one on the next request.

No network, no external model, no embeddings, and no file reads outside the configured state directory / the package itself.

## Tools

All tools return an object with `ok`; errors are structured as `{ok:false,error:{type,message}}`. Tool names and key arguments:

| Tool | Purpose | Key constraints |
|---|---|---|
| `memory_v2_health` | Read-only snapshot (cold start, plugins, store counts, circuit, write lock, session gate, counters). | Safe before confirmation. |
| `memory_v2_confirm_start` | Explicit cold-start confirmation; activates the store. | Only call after the user explicitly confirms. `by` must equal the fixed confirmation token **`主人`** (Chinese for “owner”); this is a protocol confirmation phrase, **not authentication or an identity/permission boundary**. The default is that token. The tool description deliberately says not to self-confirm. |
| `memory_v2_recover_plugins` | Recover deferred plugins in order `recall → consolidate → embedding`. | Must already be confirmed; not automatic. |
| `memory_v2_remember` | Add a memory (`text` required; optional kind/title/tags/importance/confidence/retention/supersedes/item_id/home/who/write_wait_ms). | Uses the cold-start gate and write lock. `home` defaults to `default`; `who` defaults to `memory-v2`. |
| `memory_v2_recall` | Budgeted search; returns hits, `degraded`/`reason`, `spent`, `total_tokens`, `confidence_hint`, `abstain_suggested`. | Default 200 candidates / 1500 tokens / 500 ms / top-k 3. Unconfirmed calls return `degraded=true, reason=cold_start_unconfirmed, hits=[]`. |
| `memory_v2_observe_session` | Session-size gate. | Before confirmation/recovery it returns `hold` (`cold_start_blocked`); once ready, `archive_and_rotate` at ≥120k tokens (or hard log bytes) with `auto_continue=false` and a next session id. |
| `memory_v2_compact` | Heavy maintenance: exact-duplicate active bodies by SHA-256 are retired (not deleted); skips records with missing bodies. | Requires confirmation; timeout/circuit returns degraded results rather than throwing. |
| `memory_v2_shrink_for_reinjection` | Pure function that makes old messages smaller while keeping the recent window intact. | Does not mutate the input list or write state; supports string and block-list content. |

`degraded=true` is not automatically an error. Reasons include `budget_tokens`, `budget_candidates`, `cold_start_unconfirmed`, `plugin_deferred`, `timeout`, `circuit_open`, `duplicate_turn`, and `empty_query`.

**Confirmation token note:** the word `主人` is a public protocol literal only (the exact string that must be passed to `confirm_start`). It is not a credential, account name, or personal data. The application/user must still perform the actual “do you want to start?” decision.

## Data directory and resources

All persistent data lives in `stateDir` (created on demand). Typical files:

- `index.jsonl` — pointer/row metadata (no body text); last row for an id wins.
- `bodies.jsonl` — body text per id.
- `schema.json` — state-format version. Unknown future versions and corrupt/unreadable schema files fail closed.
- `coldstart.json`, `sessions.json`, `sessions_archive.jsonl` — cold-start state, session gates, and archived session records.
- `quarantine.jsonl` — malformed input lines kept (base64) for diagnosis.
- `supersede.journal.json`, `*.prev`, `*.lock`, `*.tmp*` — recovery/locking artifacts as needed.

The plugin spawns a Python worker process, reads/writes only its state directory and package files, and uses the operating system's temporary directory only during tests. It has no network permission or network client. Memory size is roughly 10 MB per 1000 records (plus a transient peak while reopening); plan disk/backups accordingly. No state encryption is provided — protect the directory with your OS permissions.

## Testing

From the package root:

```text
npm test
# or: node test/plugin_selftest.mjs
python examples/synthetic_demo.py
```

- `test/plugin_selftest.mjs` uses a fake DSH context and a temporary state directory, invokes the eight tools with clearly synthetic data, checks unmixed cold-start refusal, confirmation, recovery, remember/recall, session rotation, shrinking and compaction, then deletes the temporary state.
- `examples/synthetic_demo.py` runs the Python engine directly on synthetic data in a temporary directory and cleans up.
- The public package does not contain evaluation reports, benchmark logs, or private fixtures. Release validation was also run with the project's Python unit suite in a clean environment; those suites are kept in the project's separate development test suite.

## Limits and safety boundaries

Read these before treating the plugin as a general-purpose memory database.

- **No true semantic abstention.** `confidence_hint` and `abstain_suggested` are heuristic read-only signals. There is no semantic verifier, no `needs_user_confirm` result, and a wrong-premise or unanswerable question can still return a related memory and look confident. Treat the signals as hints, not a guarantee or a security boundary.
- **Known evaluation limitations.** In the small synthetic 32-question evaluation set, all 32 new-side recalls under the default 1500-token budget were `degraded` (mostly `budget_tokens`, some `budget_candidates`). Semantic review counted 27/32 answerable from both top-5 lists and 26/32 directly from top-1. Known misses include a a candidate-cutoff miss and two queries missed on both sides, and one hit-but-not-an-answer case. These numbers come from that specific small set and are not a general accuracy promise.
- **Lexical retrieval only.** There is no embedding model; `embedding` is a placeholder. Common-word or paraphrased queries can hit the 200-candidate cap, and long-tail queries can miss. The legacy comparison used a mechanical local index proxy + keyword-only path, not an official old-system model answer; the new engine's p50 (~11.8 ms) was about 10× the old mechanical proxy (~1.2 ms in that small test), so do not read that as a comparison of end-to-end answer latency.
- **Capacity thresholds (measured on one desktop, synthetic data; not a SLA).** Conservative daily range: ≤30k records. Above 50k needs a manual decision; >100k is not recommended for a single store. Single writes are ~1.5–1.9 ms; recall p50 is ~8–9 ms at 1k–100k. Correction/archive rewrites the whole index: ~1.0–1.3 s at 50k and ~2.7 s at 100k; writes can be delayed while that lock is held. Reopening is linear (about 4 s at 50k, 9 s at 100k; the worker request timeout is 15 s, so very large libraries need a larger timeout or sharding). RSS is roughly 10 MB per 1000 records (≈0.5 GB at 50k, ≈1 GB at 100k).
- **Concurrency limits.** This is a single-writer local foundation, not a high-concurrency store. Recommended: ≤8 concurrent writing processes, ≤16 total processes, and ≤4 processes doing archive-heavy observe storms; p99 write latency >1 s or sustained >~200 write ops/s indicates saturation. Reads are mostly independent of writers. Keep `batch_write` chunks ≤500 at under 100k records, and ≤200 at 100k+.
- **Deferred durability window.** Under lock contention, `observe` may return `persist_deferred=true` after 0.5 s and apply the decision in memory, retrying about every 5 s. If the process is hard-killed before the retry succeeds, that latest decision may not be on disk; callers must honor the returned `auto_continue=false`/archival decision immediately and not wait for disk. A graceful `shutdown` flushes with long waits and retries, and reports an explicit error if it still cannot persist. The main session table is capped at 4096; archived records are moved to `sessions_archive.jsonl` (append-only), and their ids remain blocked from auto-continue.
- **Costs and maintenance.** Every correction/archive rewrites the index (write amplification: roughly 27 MB per correction at 50k records). A `compact` time budget does not cover some setup work at extremely large sizes; `compact_timeout` is counted separately and does not open the circuit breaker. `schema.json` corruption or a future version fails closed: there is no automatic migration/export tool yet — back up the state directory.
- **Not security-certified.** No secrets are required or stored by the plugin. The confirmation token is a social/usage gate, not authentication. Validate file permissions on the state directory yourself, and do not point `stateDir` at an existing memory store you do not intend to modify.
- **Known missing features.** No UI page/sidebar; no web/service API; no multi-user access control; no automatic old-data migration; no built-in encryption; no release guarantee across DSH versions.

## Repository layout

```text
index.js                 DSH Host entry: eight memory_v2_* tools
lib/worker_client.js     persistent Python worker client (stdio JSON-lines)
memory_v2_worker.py      Python protocol bridge (one worker = one boot)
memory_v2/               core engine + store + guards + types
locale/                  UI locale metadata
icon.svg                 plugin icon
cordis.patch.yml         DSH bundle patch
docs/DETAIL.md           short public reference (tools/config/protocol)
test/plugin_selftest.mjs synthetic local self-test
examples/synthetic_demo.py synthetic direct-engine demo
```

## License and attribution

MIT. See [LICENSE](LICENSE). No third-party Python or npm libraries are bundled. DSH itself is a separate project and is not included or relicensed here. Public-build terminology was neutralized: the legacy default source label was replaced with `memory-v2`, while the fixed confirmation token `主人` remains a protocol literal as described above.
