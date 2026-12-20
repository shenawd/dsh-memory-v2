# Changelog

## 0.1.0 — public source package

- First public packaging of the Host-only `dsh-memory-v2` plugin and the `memory_v2` engine.
- Node.js Host shell registers eight `memory_v2_*` tools and manages a persistent Python worker.
- Cold-start gate, FileLock-based writer coordination, budgeted lexical recall, session archive/rotation, exact-duplicate compaction, message shrinking, correction journal, schema gate, quarantine and crash-safe JSONL storage.
-  follow-ups included: graceful `shutdown`/`flush` retries and explicit failure reporting; archived sessions beyond the main-table cap move to `sessions_archive.jsonl` but remain blocked from `auto_continue`; 64-bit generated ids; compact timeout accounting; LF-only JSONL.
- Public-build terminology is neutralized: the default source label is `memory-v2` and `home` defaults to `default`. The fixed confirmation token `主人` is kept as a public protocol literal only; it is not authentication or personal data.
- Known limits are documented in README and docs/DETAIL.md (no semantic abstention, default-budget degradation in the small synthetic evaluation, lexical-only retrieval, scale/concurrency thresholds, linear correction/reopen costs, deferred-persist durability window, fail-closed schema with no migration tool).

This package contains no network, analytics, credentials, private fixtures, or bundled third-party libraries.
