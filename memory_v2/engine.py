"""memory_v2 core engine (v0.1).

对外唯一入口：``MemoryEngine``（别名 ``MemoryHub``）。
- 低层返回 dataclass（RecallResult/RecallHit），高层 ``retrieve(request: dict)`` / ``remember(...)`` 返回契约 v0.1 形状。
- 所有重活（recall / retrieve_full / compact / batch_write / embedding）都走同一道 HeavyGate；
  任何一次重活都受合作式 Deadline 约束、受同一个 CircuitBreaker 保护；
- 写路径单写锁 FileLock（PID + 心跳 + 租约，崩溃可回收）；批量写/压缩额外走单通道闸；
- 冷启动：每次构造都是新 boot，confirm_start() 之前只读 health；confirm 后 store 先起，recall/consolidate/embedding
  由调用方逐项 recover_next_plugin() 恢复；
- 同一 (session_id, turn_id) 的检索只真正触发一次；重复调用返回本次缓存并标 degraded/dedupe，不再进重闸。
"""
from __future__ import annotations

import copy
import json
import math
import os
import re
import threading
import time
import uuid
from typing import Any, Callable, Optional

from .coldstart import ColdStartGate, ColdStartUnconfirmed, SessionSlimGate, shrink_for_reinjection
from .guards import (
    CircuitBreaker, Deadline, DeadlineExceeded, FileLock, GateBusy, HeavyGate,
    LockTimeout, Watchdog,
)
from .store import MemoryStore, utc_now_iso
from .types import (
    REASON_BUDGET_CANDIDATES, REASON_BUDGET_TOKENS, REASON_BUSY, REASON_CIRCUIT_OPEN,
    REASON_COLD_START, REASON_DUPLICATE_TURN, REASON_EMPTY_QUERY, REASON_NO_MATCH,
    REASON_PLUGIN_DEFERRED, REASON_TIMEOUT, RecallBudget, RecallHit, RecallResult,
    estimate_tokens,
)

VERSION = "memory-v2.0.2-main-20261220"
_WORD_RE = re.compile(r"[a-z0-9_]{2,}")


class MemoryEngine:
    VERSION = VERSION
    #: Hard limits exposed via get_config for adapters (aligned with RecallBudget defaults).
    LIMITS = {
        "max_candidates": 200,
        "max_injected_tokens": 1500,
        "max_retrieval_ms": 500,
        "heavy_timeout_ms": 1500,
        "timeout_grace_ms": 50,
        "max_wait_ms": 50,
        "top_k_default": 3,
        "top_k_max": 5,
        "breaker_failure_threshold": 3,
        "breaker_recovery_ms": 60000,
        "lock_ttl_ms": 30000,
        "lock_heartbeat_ms": 5000,
        "session_warn_tokens": 80000,
        "session_archive_tokens": 120000,
    }

    def __init__(
        self,
        state_dir: str,
        *,
        test_mode: bool = False,
        gate_wait_ms: float = 50.0,
        lease_s: float = 30.0,
        heartbeat_interval_s: float = 5.0,
        breaker_threshold: int = 3,
        breaker_recovery_s: float = 60.0,
        session_soft_tokens: int = 80_000,
        session_hard_tokens: int = 120_000,
        session_hard_log_bytes: int = 100 * 1024 * 1024,
        plugins: Optional[tuple[str, ...]] = None,
        clock: Callable[[], float] = time.monotonic,
        fsync_every_writes: int = 32,
        fsync_every_s: float = 0.25,
    ) -> None:
        self.state_dir = os.path.abspath(str(state_dir))
        os.makedirs(self.state_dir, exist_ok=True)
        self.test_mode = bool(test_mode)
        self._clock = clock
        self.store = MemoryStore(self.state_dir)
        self.gate = HeavyGate(self.state_dir, wait_ms=gate_wait_ms, lease_s=lease_s,
                              heartbeat_interval_s=heartbeat_interval_s)
        # write.lock：短持锁（单条 remember ~1ms）不启心跳线程；租约 30s + 死 PID 回收；
        # 长批量写循环里显式 write_lock.refresh()（见 batch_write）。否则每条例行起停线程要 ~8ms。
        # verify_on_release=False：释放免读锁文件（刚建的文件立刻读在这台机可被安全扫描拖 5-8ms）；租约 30s 兜底安全。
        self.write_lock = FileLock(
            os.path.join(self.state_dir, "write.lock"), lease_s=lease_s,
            heartbeat_interval_s=None, acquire_timeout_s=max(0.02, gate_wait_ms / 1000.0),
            verify_on_release=False,
        )
        # 合并 fsync：每次 remember 仍 flush 到 OS（重开 MemoryStore 立即可读），
        # 但 fsync 每 32 条或 0.25s 做一次（把 2 次 fsync/条的 ~6ms 摊薄）。
        self._fsync_every_writes = max(1, int(fsync_every_writes))
        self._fsync_every_s = max(0.0, float(fsync_every_s))
        self._pending_sync = 0
        self._last_sync_mono = time.monotonic()
        self.breaker = CircuitBreaker(failure_threshold=breaker_threshold,
                                      recovery_timeout_s=breaker_recovery_s, name="memory-heavy")
        self.cold = ColdStartGate(os.path.join(self.state_dir, "coldstart.json"), plugins=plugins)
        self.sessions = SessionSlimGate(
            os.path.join(self.state_dir, "sessions.json"),
            soft_context_tokens=session_soft_tokens, hard_context_tokens=session_hard_tokens,
            hard_log_bytes=session_hard_log_bytes,
        )
        self.watchdog = Watchdog(stale_after_s=60.0)
        self._lock = threading.RLock()
        self._pointers: Optional[list[dict[str, Any]]] = None
        self._ptoks: list[set[str]] = []
        # title+kind+tags 的 tokens（不含正文）。混合打分用：旧 overlap 分以它为准，正文只加小权重，
        # 这样 title=text 的干扰/对比题不会被 IDF² 翻位（见 2026-12-20 02:29 回归）。
        self._ttoks: list[set[str]] = []
        self._postings: dict[str, list[int]] = {}
        self._index_pos: dict[str, int] = {}
        self._index_dirty = True
        self.last_warm_build_ms: Optional[float] = None
        # 同轮去重：key=(session_id, turn_id) -> {"query": str, "result": RecallResult, "ts": float}
        self._turn_memo: dict[tuple[str, str], dict[str, Any]] = {}
        self._memo_ttl_s = 30.0
        # fix 修复：_turn_memo 原先无界增长（长住 worker 内存随唯一 turn 数线性泄漏，实测 5000 turn=5000 条驻留）。
        # 上限淘汰（FIFO + 过期清扫），默认 1024 条；不影响去重语义（TTL 内同 turn 仍命中缓存）。
        self._memo_max_entries = 1024
        self.counters = {
            "recall_calls": 0, "recall_ok": 0, "recall_degraded": 0,
            "heavy_calls": 0, "heavy_done": 0, "heavy_degraded": 0,
            "writes": 0, "write_locks_reclaimed_hint": 0,
            "compact_timeout": 0,
        }
        self.last_recall: Optional[dict[str, Any]] = None
        self.watchdog.beat("engine.init")
        self._replay_supersede_journal()

    # ------------------------------------------------------------------ 冷启动
    # ---- supersede intent journal（防「新条已落盘、旧条未标 superseded」的重启空窗）----
    def _supersede_journal_path(self) -> str:
        return os.path.join(self.state_dir, "supersede.journal.json")

    def _write_supersede_intent(self, new_id: str, old_ids: list[str]) -> None:
        rec = {"new_id": new_id, "old_ids": list(old_ids), "ts": time.time()}
        path = self._supersede_journal_path()
        tmp = path + f".tmp.{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(rec, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        last_err = None
        for _ in range(10):
            try:
                os.replace(tmp, path)
                return
            except PermissionError as exc:
                last_err = exc
                time.sleep(0.005)
        raise last_err  # type: ignore[misc]

    def _clear_supersede_intent(self) -> None:
        try:
            os.remove(self._supersede_journal_path())
        except FileNotFoundError:
            pass

    def _replay_supersede_journal(self) -> None:
        """启动时重放未完成更正：新条在、旧条未改 → 补标旧条 superseded；新条不在 → 丢弃意图。"""
        path = self._supersede_journal_path()
        try:
            with open(path, "r", encoding="utf-8") as fh:
                rec = json.load(fh)
        except FileNotFoundError:
            return
        except Exception:
            # 损坏的意图文件移开留证，不让启动卡住
            try:
                os.replace(path, path + ".corrupt")
            except OSError:
                pass
            return
        new_id = rec.get("new_id")
        old_ids = [str(x) for x in (rec.get("old_ids") or [])]
        if new_id and self.store.item(new_id) is not None:
            if old_ids:
                try:
                    # fix：重放会整份重写 index.jsonl，必须持写锁——否则与另一进程重写互相覆盖。
                    self.write_lock.acquire(op="supersede_replay", timeout=2.0)
                    try:
                        self.store.mark_superseded(old_ids, new_id)
                    finally:
                        self.write_lock.release()
                except Exception:
                    return  # 保留意图，下次启动再试
        self._clear_supersede_intent()

    def confirm_start(self, by: str = "主人") -> dict[str, Any]:
        """Owner confirmation activates the store; recover the remaining plugins one by one."""
        return self.cold.confirm(by=by)

    def recover_next_plugin(self) -> Optional[str]:
        name = self.cold.load_next_plugin()
        if name == "recall":
            self.warm_recall_index()
        return name

    def warm_recall_index(self) -> Optional[float]:
        """recall 插件恢复时预热指针索引（启动 warmup 阶段，不占每次检索的 500ms 预算）。

        5 万条记忆时首次建索引 >500ms：若等第一次 recall 才建，会被 deadline 判超时。这里在「恢复 recall 插件」的启动阶段一次建好；之后 remember / batch_write /
        compact 增量维护索引，不再整表失效。
        """
        t0 = time.monotonic()
        try:
            self._ensure_index(None)
            self.last_warm_build_ms = round((time.monotonic() - t0) * 1000.0, 2)
            return self.last_warm_build_ms
        except Exception:
            # 预热失败不阻塞插件恢复；后续 recall 仍会在自己的预算内决定成功/降级
            self.last_warm_build_ms = None
            return None

    def recover_plugins(self) -> list[str]:
        out: list[str] = []
        while True:
            name = self.recover_next_plugin()
            if name is None:
                break
            out.append(name)
        return out

    def cold_start_status(self) -> dict[str, Any]:
        return self.cold.status()

    # ------------------------------------------------------------------ 指针索引
    def _invalidate_index(self) -> None:
        with self._lock:
            self._pointers = None
            self._ptoks = []
            self._ttoks = []
            self._postings = {}
            self._index_pos = {}

    def _pointer_from_item(self, item: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": item["id"], "title": item.get("title", ""), "kind": item.get("kind", ""),
            "tags": list(item.get("tags") or []), "importance": item.get("importance", 0.5),
            "status": item.get("status", "active"), "home": item.get("home", "default"),
            "pointer": item.get("pointer"), "created_at": item.get("created_at", ""),
            "updated_at": item.get("updated_at", ""),
        }

    def _append_index_entry(self, item_id: str) -> None:
        """索引已存在时：追加一条新门牌（增量维护，不重建整表）。"""
        if self._pointers is None:
            return
        if item_id in self._index_pos:
            return
        it = self.store.item(item_id)
        if it is None:
            return
        with self._lock:
            if self._pointers is None or item_id in self._index_pos:
                return
            ptr = self._pointer_from_item(it)
            idx = len(self._pointers)
            base = " ".join([ptr.get("title", ""), ptr.get("kind", "")] + [str(t) for t in (ptr.get("tags") or [])])
            ttoks = self._tokens(base)
            body = self.store.body(item_id) or ""
            toks = self._tokens(base + " " + body)
            self._pointers.append(ptr)
            self._ptoks.append(toks)
            self._ttoks.append(ttoks)
            self._index_pos[item_id] = idx
            for t in toks:
                self._postings.setdefault(t, []).append(idx)

    def _update_index_status(self, item_id: str, status: str) -> None:
        if self._pointers is None:
            return
        idx = self._index_pos.get(item_id)
        if idx is not None:
            self._pointers[idx]["status"] = status

    @staticmethod
    def _tokens(text: str) -> set[str]:
        low = (text or "").lower()
        toks: set[str] = set(_WORD_RE.findall(low))
        cjk = [ch for ch in (text or "") if 0x3400 <= ord(ch) <= 0x9FFF or 0xF900 <= ord(ch) <= 0xFAFF]
        for i in range(len(cjk) - 1):
            toks.add(cjk[i] + cjk[i + 1])
        if len(cjk) == 1:
            toks.add(cjk[0])
        return toks

    def _ensure_index(self, deadline: Optional[Deadline] = None) -> None:
        """只读 store.pointers()（无正文）建立：token 倒排 → 指针下标。"""
        if self._pointers is not None:
            return
        pointers = self.store.pointers()
        ptoks: list[set[str]] = []
        ttoks_list: list[set[str]] = []
        postings: dict[str, list[int]] = {}
        for i, p in enumerate(pointers):
            if deadline is not None and (i & 63) == 0:
                deadline.check("pointer index")
            # 2026-12-20 模糊化索引测试：正文也进倒排（此前只 title+kind+tags，模糊线索 miss）。
            # 候选按查询词 postings 稀有→常见前 200；打分 = title 旧 overlap 为主 + body-only 词的 IDF² 小权重
            # （见 recall；body 只补分，不改 title 的排序基线，避免干扰/对比题被翻位）。
            base = " ".join([p.get("title", ""), p.get("kind", "")] + [str(t) for t in (p.get("tags") or [])])
            body = self.store.body(p["id"]) or ""
            ttoks = self._tokens(base)
            toks = self._tokens(base + " " + body)
            ptoks.append(toks)
            ttoks_list.append(ttoks)
            for t in toks:
                postings.setdefault(t, []).append(i)
            self.watchdog.beat("index.build")
        self._pointers = pointers
        self._ptoks = ptoks
        self._ttoks = ttoks_list
        self._postings = postings
        self._index_pos = {p["id"]: i for i, p in enumerate(pointers)}
        self._index_dirty = False

    # ------------------------------------------------------------------ 写路径
    def remember(self, text: str, *, kind: str = "fact", title: Optional[str] = None,
                 tags: Optional[list[str]] = None, home: str = "default",
                 source: Any = None, importance: float = 0.5, confidence: float = 0.8,
                 retention: str = "normal", supersedes: Optional[list[str]] = None,
                 item_id: Optional[str] = None, who: str = "memory-v2",
                 write_wait_ms: Optional[float] = None) -> dict[str, Any]:
        """单条写入：必须先 confirm_start()；拿写锁（PID+心跳+租约）后落正文再落门牌。"""
        self.cold.require("store")
        wait_s = (self.gate.wait_ms if write_wait_ms is None else max(0.0, write_wait_ms)) / 1000.0
        self.watchdog.beat("remember.begin")
        # FileLock.acquire 失败会抛 LockTimeout；这里让异常上抛给调用方决定是否重试
        self.write_lock.acquire(op="remember", timeout=wait_s)
        item = None
        journal_pending = False
        try:
            item, body = self.store.new_item(
                text=text, kind=kind, title=title, tags=tags, home=home, source=source,
                importance=importance, confidence=confidence, retention=retention,
                supersedes=supersedes, item_id=item_id, who=who,
            )
            if supersedes:
                self._write_supersede_intent(item["id"], list(supersedes))
                journal_pending = True
            self.store.append_item(item, body, fsync=False)
            if supersedes:
                self.store.mark_superseded(list(supersedes), item["id"])
                self._clear_supersede_intent()
                journal_pending = False
            # 增量维护指针索引（不整表失效；否则 5 万条时下一次 recall 会重建超时）
            if self._pointers is not None:
                self._append_index_entry(item["id"])
                for oid in (supersedes or []):
                    self._update_index_status(oid, "superseded")
            self._pending_sync += 1
            now_m = time.monotonic()
            if self._pending_sync >= self._fsync_every_writes or (now_m - self._last_sync_mono) >= self._fsync_every_s:
                self.store.sync()
                self._pending_sync = 0
                self._last_sync_mono = now_m
            self.counters["writes"] += 1
            self.watchdog.beat("remember.done")
            return dict(item)
        except Exception:
            # 若新条没落成，撤回意图；若新条已落成（如 mark_superseded 失败），保留 journal 供重开重放。
            if journal_pending and (item is None or self.store.item(item.get("id")) is None):
                self._clear_supersede_intent()
            raise
        finally:
            self.write_lock.release()

    def batch_write(self, items: list[dict[str, Any]], *, time_budget_ms: float = 1500.0,
                    test_delay_ms: int = 0) -> dict[str, Any]:
        """批量写入属于重活：HeavyGate + Deadline + CircuitBreaker + 单写锁。"""

        written: list[str] = []
        sup_ids: list[str] = []

        def work(deadline: Deadline) -> dict[str, Any]:
            self._simulate_delay(deadline, test_delay_ms)
            self.write_lock.acquire(op="batch_write", timeout=max(0.02, (time_budget_ms / 1000.0)))
            try:
                for i, spec in enumerate(items):
                    deadline.check("batch_write")
                    if not isinstance(spec, dict):
                        raise ValueError("each batch item must be a dict of remember() kwargs")
                    kw = dict(spec)
                    body = kw.pop("text")
                    it, b = self.store.new_item(text=body, **kw)
                    if it.get("supersedes"):
                        self._write_supersede_intent(it["id"], list(it["supersedes"]))
                    self.store.append_item(it, b, fsync=False)
                    if it.get("supersedes"):
                        self.store.mark_superseded(list(it["supersedes"]), it["id"])
                        self._clear_supersede_intent()
                        sup_ids.extend(it["supersedes"])
                    written.append(it["id"])
                    if (i & 31) == 0:
                        self.write_lock.refresh()
                        self.store.sync()
                        self._pending_sync = 0
                        self._last_sync_mono = time.monotonic()
                        self.watchdog.beat("batch_write")
            finally:
                try:
                    self.store.sync()  # 含中途 DeadlineExceeded：把已经写入/已 flush 的部分落盘
                    self._pending_sync = 0
                    self._last_sync_mono = time.monotonic()
                finally:
                    self.write_lock.release()
                # 增量维护索引（含中途 deadline 超时已写入的部分），不整表失效
                if self._pointers is not None:
                    for iid in written:
                        self._append_index_entry(iid)
                    for oid in sup_ids:
                        self._update_index_status(oid, "superseded")
            self.counters["writes"] += len(written)
            return {"written": len(written), "ids": written}

        res = self._run_heavy("batch_write", work, time_budget_ms=time_budget_ms,
                              partial_out=lambda: {"written": len(written), "ids": list(written), "partial": True})
        return res

    def compact(self, *, time_budget_ms: float = 1500.0, test_delay_ms: int = 0) -> dict[str, Any]:
        """压缩/整理（重活）：同 sha256 正文的旧重复条目只留最早 active 的一条，其余 retire（不删）。"""

        def work(deadline: Deadline) -> dict[str, Any]:
            self._simulate_delay(deadline, test_delay_ms)
            self.store.sync()  # 先落盘此前合并 fsync 的追加写入（幂等）
            pointers = self.store.pointers()
            deadline.check("compact.pointers")
            seen: dict[str, str] = {}
            duplicate_ids: list[str] = []
            missing_body_ids: list[str] = []
            for i, p in enumerate(pointers):
                if (i & 31) == 0:
                    deadline.check("compact")
                if p.get("status") != "active":
                    continue
                body = self.store.body(p["id"])
                if body is None:
                    # 门牌在、正文缺失的孤儿：不能把一堆「空正文」当成同 sha256 重复而互相 retire/误归档。
                    missing_body_ids.append(p["id"])
                    continue
                key = _hash_text(body)
                if key in seen:
                    duplicate_ids.append(p["id"])
                else:
                    seen[key] = p["id"]
            archived = 0
            if duplicate_ids:
                self.write_lock.acquire(op="compact", timeout=max(0.02, time_budget_ms / 1000.0))
                try:
                    archived = self.store.archive(duplicate_ids)
                finally:
                    self.write_lock.release()
                if self._pointers is not None:
                    for oid in duplicate_ids:
                        self._update_index_status(oid, "retired")
            return {"scanned": len(pointers), "archived": archived, "retired": archived,
                    "skipped_missing_body": len(missing_body_ids)}

        return self._run_heavy("compact", work, time_budget_ms=time_budget_ms)

    def _simulate_delay(self, deadline: Deadline, delay_ms: int) -> None:
        """故障注入：只在 test_mode 生效；在闸内占用真实时间并检查截止时间。"""
        if not self.test_mode or not delay_ms:
            return
        end = time.monotonic() + max(0, int(delay_ms)) / 1000.0
        while True:
            deadline.check("simulated work")
            left = end - time.monotonic()
            if left <= 0:
                break
            time.sleep(min(0.005, left, max(0.0, deadline.remaining_ms() / 1000.0)))

    # ------------------------------------------------------------------ 重活统一编排
    def _run_heavy(self, kind: str, work: Callable[[Deadline], Any], *,
                   time_budget_ms: float = 1500.0, wait_ms: Optional[float] = None,
                   test_delay_ms: int = 0, partial_out: Optional[Callable[[], Optional[dict]]] = None) -> dict[str, Any]:
        wall0 = time.time() * 1000.0
        task_id = f"task-{uuid.uuid4().hex[:12]}"
        base: dict[str, Any] = {
            "task_id": task_id, "kind": kind, "status": "degraded", "degraded": True,
            "reason": None, "degraded_reason": None, "result": None,
            "acquired_at_ms": None, "released_at_ms": None,
            "degraded_elapsed_ms": 0.0, "backend_calls": 1,
        }
        self.counters["heavy_calls"] += 1
        self.watchdog.beat(f"heavy.{kind}.begin")

        def degraded(reason: str) -> dict[str, Any]:
            base["degraded"] = True
            base["reason"] = reason
            base["degraded_reason"] = reason
            base["degraded_elapsed_ms"] = round(time.time() * 1000.0 - wall0, 3)
            self.counters["heavy_degraded"] += 1
            return base

        if not self.cold.confirmed:
            return degraded("cold_start_unconfirmed")
        if not self.cold.is_active("consolidate"):
            return degraded("plugin_deferred")
        if not self.breaker.allow():
            return degraded("circuit_open")
        wait = self.gate.wait_ms if wait_ms is None else wait_ms
        try:
            with self.gate.slot(kind, wait_ms=wait):
                base["acquired_at_ms"] = time.time() * 1000.0
                deadline = Deadline(time_budget_ms)
                try:
                    self._simulate_delay(deadline, test_delay_ms)
                    value = work(deadline)
                    self.breaker.record_success()
                    base.update(status="done", degraded=False, reason=None, degraded_reason=None, result=value)
                    self.counters["heavy_done"] += 1
                except DeadlineExceeded:
                    # fix：超时但已有进展（partial written>0）不算后端故障，不记熔断失败；
                    # 返回已写条数便于续写；零进展超时照旧记。
                    partial = partial_out() if partial_out else None
                    if kind == "compact":
                        # compact 是纯本地扫描，零进展超时=库大扫不完，不是后端故障；
                        # 不记 breaker failure，单独计 compact_timeout 供告警；recall/batch_write 照旧熔断。
                        self.counters["compact_timeout"] += 1
                        base.update(status="degraded", degraded=True, reason="timeout", degraded_reason="timeout")
                    elif partial and partial.get("written", 0) > 0:
                        base.update(status="degraded", degraded=True, reason="timeout", degraded_reason="timeout",
                                    result=partial)
                    else:
                        self.breaker.record_failure()
                        base.update(status="degraded", degraded=True, reason="timeout", degraded_reason="timeout")
                    base["degraded_elapsed_ms"] = round(time.time() * 1000.0 - wall0, 3)
                    self.counters["heavy_degraded"] += 1
                except Exception as exc:  # 业务错误：记失败但不吞，返回可读降级
                    # fix：参数错误（重复 id/坏字段）与写锁忙不是后端故障，不能打开熔断。
                    if isinstance(exc, (ValueError, TypeError)):
                        base.update(status="degraded", degraded=True, reason="invalid_argument",
                                    degraded_reason=f"invalid_argument: {exc!r}"[:300])
                    elif isinstance(exc, LockTimeout):
                        base.update(status="degraded", degraded=True, reason="write_lock_busy",
                                    degraded_reason=f"write_lock_busy: {exc}"[:300])
                    else:
                        self.breaker.record_failure()
                        base.update(status="degraded", degraded=True, reason="error", degraded_reason=f"error: {exc!r}")
                    # ：invalid_argument 等异常路径若有已写进展，回传 written/ids/partial 供上层续写
                    partial = partial_out() if partial_out else None
                    if partial and partial.get("written", 0) > 0:
                        base["result"] = partial
                    base["degraded_elapsed_ms"] = round(time.time() * 1000.0 - wall0, 3)
                    self.counters["heavy_degraded"] += 1
                finally:
                    base["released_at_ms"] = time.time() * 1000.0
        except GateBusy:
            self.breaker.release_probe()  # 半开探测未真正执行，归还名额
            return degraded("gate_busy")
        self.watchdog.beat(f"heavy.{kind}.done")
        return base

    def heavy_task(self, kind: str, payload: Any = None, *, turn_id: Optional[str] = None,
                   time_budget_ms: float = 1500.0, test_delay_ms: int = 0) -> dict[str, Any]:
        """契约里的 heavy op：retrieve_full / compact / batch_write / embedding（后两者里 embedding 未接模型，只做占位占闸）。"""
        if kind == "compact":
            return self.compact(time_budget_ms=time_budget_ms, test_delay_ms=test_delay_ms)
        if kind == "batch_write":
            items = payload if isinstance(payload, list) else (payload or {}).get("items", []) if isinstance(payload, dict) else []
            return self.batch_write(items, time_budget_ms=time_budget_ms, test_delay_ms=test_delay_ms)
        if kind in ("retrieve_full", "embedding"):
            def work(deadline: Deadline) -> dict[str, Any]:
                self._simulate_delay(deadline, test_delay_ms)
                n = 0
                for i in range(10_000):
                    if (i & 255) == 0:
                        deadline.check(kind)
                    n += 1
                return {"kind": kind, "ticks": n, "note": "v0.1 placeholder heavy op (no external embedding model)"}
            return self._run_heavy(kind, work, time_budget_ms=time_budget_ms)
        return {"task_id": f"task-{uuid.uuid4().hex[:12]}", "kind": kind, "status": "degraded",
                "degraded": True, "reason": "unknown_kind", "degraded_reason": "unknown_kind",
                "result": None, "acquired_at_ms": None, "released_at_ms": None, "backend_calls": 0}

    # ------------------------------------------------------------------ 读路径（按需取 + 硬预算）
    def recall(self, query: str, *, top_k: Optional[int] = None, budget: Optional[RecallBudget] = None,
               turn_id: Optional[str] = None, session_id: str = "default",
               request_id: Optional[str] = None, test_delay_ms: int = 0) -> RecallResult:
        budget = budget or RecallBudget()
        # 硬顶钳制（契约 §3）：直接调用 recall 也不能绕过 512 候选 / 3000 token / 1500ms 硬上限
        hard_candidates = min(int(budget.max_candidates), 512)
        hard_tokens = min(int(budget.max_tokens), 3000)
        hard_time_ms = min(float(budget.time_budget_ms), 1500.0)
        over_hard = (int(budget.max_candidates) > 512 or int(budget.max_tokens) > 3000
                     or float(budget.time_budget_ms) > 1500.0)
        t0 = time.monotonic()
        rid = request_id or f"req-{uuid.uuid4().hex[:12]}"
        k = int(top_k) if top_k is not None else int(budget.top_k)
        # 契约 top_k ∈ [1,5]：越界即钳制并记 budget_candidates
        # （fix 修复：原先 top_k=0 会静默返回 0 命中且 degraded=False，调用方无法区分「没有命中」与「参数无效」）
        topk_clamped = k > 5 or k < 1
        if topk_clamped:
            k = max(1, min(5, k))
        spent: dict[str, Any] = {
            "request_id": rid, "candidates": 0, "candidates_scanned": 0,
            "injected_tokens": 0, "duration_ms": 0.0, "truncated": False,
            "memo_hit": False, "query": query,
        }
        self.counters["recall_calls"] += 1
        memo_key = (str(session_id), str(turn_id)) if turn_id is not None else None

        def out(*, hits: Optional[list[RecallHit]] = None, degraded: bool, reason: Optional[str]) -> RecallResult:
            spent["duration_ms"] = round((time.monotonic() - t0) * 1000.0, 3)
            spent["injected_tokens"] = sum(h.tokens for h in (hits or []))
            res = RecallResult(hits=list(hits or []), degraded=degraded, reason=reason, spent=spent)
            if degraded:
                self.counters["recall_degraded"] += 1
            else:
                self.counters["recall_ok"] += 1
            self.last_recall = dict(spent, degraded=degraded, reason=reason, returned=len(res.hits))
            # 同一轮只触发一次：**只缓存真正成功的检索结果**（degraded 不缓存：冷启动/未恢复/超时/
            # 熔断/busy/预算降级都不能污染同轮缓存）；成功同轮重复调用仍走 duplicate_turn（backend_calls=0）。
            if (memo_key is not None and not spent.get("memo_hit")
                    and degraded is False and reason is None):
                with self._lock:
                    if len(self._turn_memo) >= self._memo_max_entries:
                        now_m2 = time.monotonic()
                        for k2 in [k2 for k2, v2 in self._turn_memo.items() if now_m2 - v2["ts"] > self._memo_ttl_s]:
                            self._turn_memo.pop(k2, None)
                        while len(self._turn_memo) >= self._memo_max_entries:
                            self._turn_memo.pop(next(iter(self._turn_memo)))  # FIFO 逐出最旧
                    self._turn_memo[memo_key] = {"query": query, "result": copy.deepcopy(res), "ts": time.monotonic()}
            return res

        # 1) 冷启动：未确认 / 插件未恢复 → 立即降级（不排队、不触发任何重活）
        if not self.cold.confirmed:
            return out(degraded=True, reason=REASON_COLD_START)
        if not self.cold.is_active("recall"):
            return out(degraded=True, reason=REASON_PLUGIN_DEFERRED)
        # 2) 同一轮去重（只对带 turn_id 的调用；30s 内）——先查缓存，不占重闸、不消耗半开探测名额
        if memo_key is not None:
            now_m = time.monotonic()
            with self._lock:
                cached = self._turn_memo.get(memo_key)
                if cached is not None and now_m - cached["ts"] > self._memo_ttl_s:
                    self._turn_memo.pop(memo_key, None)
                    cached = None
            if cached is not None:
                if cached.get("query") != query:
                    # 同 turn 换了 query：不能把上一条查询的缓存当结果（maintenance t02 / ⑧ N9）；作废旧缓存、正常检索。
                    with self._lock:
                        self._turn_memo.pop(memo_key, None)
                    cached = None
            if cached is not None:
                res = copy.deepcopy(cached["result"])
                res.degraded = True
                res.reason = REASON_DUPLICATE_TURN
                res.spent = dict(res.spent, memo_hit=True, cached_result_used=True)
                spent["memo_hit"] = True
                spent.update({k2: res.spent.get(k2) for k2 in ("candidates", "candidates_scanned", "injected_tokens", "duration_ms")})
                self.last_recall = dict(spent, degraded=True, reason=REASON_DUPLICATE_TURN, returned=len(res.hits))
                self.counters["recall_degraded"] += 1
                return res
        # 3) 熔断：打开期不空转；半开只放一个探测，放出后必须 record_success / record_failure / release_probe
        if not self.breaker.allow():
            return out(degraded=True, reason=REASON_CIRCUIT_OPEN)
        # 4) 单通道闸：等不到就降级（不无限等）
        try:
            with self.gate.slot("recall", wait_ms=budget.wait_ms):
                deadline = Deadline(hard_time_ms)
                degraded_reason: Optional[str] = REASON_BUDGET_TOKENS if over_hard else None
                truncated = bool(over_hard)
                try:
                    self._simulate_delay(deadline, test_delay_ms)
                    self._ensure_index(deadline)
                    deadline.check("recall.pointers")
                    q_toks = self._tokens(query or "")
                    if not q_toks:
                        self.breaker.record_success()
                        # fix 修复：空 token 查询原先 degraded=False/reason=None，与「正常无命中」不可区分；
                        # 现明确标 degraded + reason=empty_query（REASON_EMPTY_QUERY 常量原先定义了却从未使用）。
                        res = out(degraded=True, reason=degraded_reason or REASON_EMPTY_QUERY)
                        res.spent["reason_note"] = REASON_EMPTY_QUERY
                        res.confidence_hint = "none"
                        res.abstain_suggested = True
                        return res
                    # 指针候选：只通过倒排命中（索引 token 现在含 title/kind/tags/text，但查询期不扫正文）
                    # IDF² 打分的 idf 先按查询 token 算好（N=当前指针数，df=postings 长度；增量写入自动生效）
                    n_docs = len(self._pointers or [])
                    q_idf = {t: math.log(1.0 + n_docs / max(1, len(self._postings.get(t, ())))) for t in q_toks}
                    candidates: list[int] = []
                    seen_idx: set[int] = set()
                    deadline.check("recall.postings")
                    # 稀有词优先入候选：带唯一序号（如 soakuniq02999 / 批次号）的查询，即使同时含极常见词
                    # 导致候选并集 >200 被截断，唯一 token 命中的那条也会落在前 200 个候选里不被挤掉。
                    for t in sorted(q_toks, key=lambda _t: len(self._postings.get(_t, ()))):  # type: ignore[arg-type]
                        for idx in self._postings.get(t, ()):  # type: ignore[arg-type]
                            if idx not in seen_idx:
                                seen_idx.add(idx)
                                candidates.append(idx)
                    total_candidates = len(candidates)
                    spent["candidates"] = total_candidates
                    if total_candidates >= hard_candidates:  # 达到上限即截断并降级（契约 G2）
                        truncated = True
                        degraded_reason = REASON_BUDGET_CANDIDATES
                        candidates = candidates[:hard_candidates]
                    scored: list[tuple[float, str, int]] = []
                    scanned = 0
                    for idx in candidates:
                        if (scanned & 127) == 0:
                            deadline.check("recall.score")
                        scanned += 1
                        ptr = self._pointers[idx]  # type: ignore[index]
                        if ptr.get("status") != "active":
                            continue
                        shared = q_toks & self._ptoks[idx]
                        if not shared:
                            continue
                        # 混合打分（2026-12-20 02:30 为兼容干扰 50 轮回归）：
                        # ① title+kind+tags 的旧 overlap 分（+0.2×importance）为主——title=text 的干扰/对比题
                        #    与旧版排序完全一致，不会被 IDF² 翻位；
                        # ② 仅正文额外命中的 token（不在 title tokens 里的）按 IDF² 加小权重 0.01，让
                        #    「标题短、正文明细」的模糊线索仍能找到（v2 160/160 top3）。
                        title_toks = self._ttoks[idx]
                        title_ov = len(q_toks & title_toks)
                        body_only = shared - title_toks
                        score = round(
                            title_ov
                            + 0.2 * float(ptr.get("importance", 0.5))
                            + 0.01 * sum(q_idf.get(t, 0.0) ** 2 for t in body_only),
                            6,
                        )
                        scored.append((score, str(ptr["id"]), idx))
                    spent["candidates_scanned"] = scanned
                    scored.sort(key=lambda x: (-x[0], x[1]))
                    if not scored:
                        self.breaker.record_success()
                        spent["truncated"] = truncated
                        # maintenance ：零命中也必须给 abstain 提示（最该拒答的场景原先绕过置信块）
                        res0 = out(degraded=degraded_reason is not None, reason=degraded_reason)
                        res0.confidence_hint = "none"
                        res0.abstain_suggested = True
                        if memo_key is not None:
                            with self._lock:
                                cached0 = self._turn_memo.get(memo_key)
                                if cached0 is not None and cached0.get("query") == query:
                                    cached0["result"].confidence_hint = "none"
                                    cached0["result"].abstain_suggested = True
                        return res0
                    # 取 top-k 正文，受 token 硬预算约束（超了截断当前条/丢弃后续条 → degraded=budget_tokens）
                    hits: list[RecallHit] = []
                    tokens_used = 0
                    for score, iid, idx in scored[:k]:
                        deadline.check("recall.load_body")
                        it = self.store.item_with_text(iid)
                        if it is None:
                            continue
                        body = it.get("text") or ""
                        tk = estimate_tokens(body, deadline)
                        remaining = hard_tokens - tokens_used
                        hit_truncated = False
                        if tk > remaining:
                            truncated = True
                            if degraded_reason is None:
                                degraded_reason = REASON_BUDGET_TOKENS
                            if remaining <= 0 or hits:
                                break
                            body = _truncate_to_tokens(body, remaining, deadline)
                            tk = estimate_tokens(body, deadline)
                            hit_truncated = True
                        hits.append(RecallHit(
                            id=iid, text=body, score=score, ts=it.get("created_at", ""),
                            kind=it.get("kind", ""), tags=list(it.get("tags") or []),
                            tokens=tk, truncated=hit_truncated,
                            missing_body=not self.store.has_body(iid),
                            title_overlap=len(q_toks & self._ttoks[idx]),
                            body_only_idf2=round(sum(q_idf.get(t, 0.0) ** 2
                                                     for t in (q_toks & self._ptoks[idx]) - self._ttoks[idx]), 6),
                        ))
                        tokens_used += tk
                        if hit_truncated:
                            break
                    if topk_clamped and degraded_reason is None:
                        degraded_reason = REASON_BUDGET_CANDIDATES
                    self.breaker.record_success()
                    self.watchdog.beat("recall.done")
                    spent["truncated"] = truncated
                    res = out(hits=hits, degraded=degraded_reason is not None, reason=degraded_reason)
                    # fix：置信度提示（启发式、只读，不改变命中/排序/降级语义）——
                    # top1 对查询 token 的覆盖率 + 是否有标题重叠；覆盖率低（如错误前提只蹭到
                    # 通用 bigram）→ confidence_hint="low" + abstain_suggested=True，供上层拒答。
                    if not res.hits:
                        res.confidence_hint = "none"
                        res.abstain_suggested = True
                    else:
                        top1_idx = self._index_pos.get(res.hits[0].id)
                        cov = (len(q_toks & self._ptoks[top1_idx]) / max(1, len(q_toks))) if top1_idx is not None else 0.0
                        if (res.hits[0].title_overlap >= 1 and cov >= 0.5) or cov >= 0.75:
                            res.confidence_hint = "high"
                            res.abstain_suggested = False
                        else:
                            res.confidence_hint = "low"
                            res.abstain_suggested = True
                    # fix：缓存是在 out() 里 deepcopy 的，那时提示还没挂上 → 同轮第二次（duplicate_turn）
                    # 也必须有 confidence_hint/abstain_suggested。
                    if memo_key is not None:
                        with self._lock:
                            cached_after = self._turn_memo.get(memo_key)
                            if cached_after is not None and cached_after.get("query") == query:
                                cached_after["result"].confidence_hint = res.confidence_hint
                                cached_after["result"].abstain_suggested = res.abstain_suggested
                    return res
                except DeadlineExceeded:
                    self.breaker.record_failure()
                    return out(degraded=True, reason=REASON_TIMEOUT)
                except Exception as exc:
                    self.breaker.record_failure()
                    r = out(degraded=True, reason="error")
                    r.spent["error"] = repr(exc)
                    return r
        except GateBusy:
            self.breaker.release_probe()  # 半开探测器没真正执行，归还名额
            return out(degraded=True, reason=REASON_BUSY)

    def retrieve(self, request: dict[str, Any]) -> dict[str, Any]:
        """契约 RetrieveRequest(dict) → RetrieveResponse(dict)。供适配器/上层使用。"""
        req = dict(request or {})
        request_id = req.get("request_id") or f"req-{uuid.uuid4().hex[:12]}"
        session_id = req.get("session_id") or "default"
        turn_id = req.get("turn_id")
        purpose = req.get("purpose") or "memory"
        query = req.get("query") or ""
        bspec = dict(req.get("budget") or {})
        top_k = int(req.get("top_k") or bspec.get("top_k") or self.LIMITS["top_k_default"])
        max_candidates = int(bspec.get("max_candidates") or self.LIMITS["max_candidates"])
        max_tokens = int(bspec.get("max_tokens") or self.LIMITS["max_injected_tokens"])
        deadline_ms = float(bspec.get("deadline_ms") or bspec.get("time_budget_ms") or self.LIMITS["max_retrieval_ms"])
        # 硬上限封顶（不允许调用方超过系统硬上限）：top_k≤5, candidates≤512, tokens≤3000, deadline≤1500ms
        over_hard = False
        if top_k > self.LIMITS["top_k_max"]:
            top_k = self.LIMITS["top_k_max"]; over_hard = True
        if max_candidates > 512:
            max_candidates = 512; over_hard = True
        if max_tokens > 3000:
            max_tokens = 3000; over_hard = True
        if deadline_ms > 1500:
            deadline_ms = 1500.0; over_hard = True
        budget = RecallBudget(max_candidates=max(1, max_candidates), max_tokens=max(1, max_tokens),
                              time_budget_ms=max(1.0, deadline_ms), top_k=max(1, top_k),
                              wait_ms=float(bspec.get("wait_ms") or 0.0))
        test_delay_ms = int(req.get("test_delay_ms") or bspec.get("test_delay_ms") or 0)
        r = self.recall(query, top_k=top_k, budget=budget, turn_id=turn_id, session_id=session_id,
                        request_id=request_id, test_delay_ms=test_delay_ms)
        reason_map = {
            REASON_BUSY: "gate_busy", REASON_TIMEOUT: "timeout",
            REASON_BUDGET_TOKENS: "over_budget", REASON_BUDGET_CANDIDATES: "over_budget",
            REASON_CIRCUIT_OPEN: "circuit_open", REASON_COLD_START: "cold_start",
            REASON_PLUGIN_DEFERRED: "cold_start", REASON_DUPLICATE_TURN: "dedupe_hit",
        }
        reason = reason_map.get(r.reason, r.reason) if r.reason else None
        if over_hard and not r.degraded:
            r.degraded = True
            reason = "over_budget"
        items: list[dict[str, Any]] = []
        injected_parts: list[str] = []
        for h in r.hits:
            base = self.store.item(h.id) or {"id": h.id}
            item = dict(base)
            item.update({"text": h.text, "score": h.score, "tokens": h.tokens, "truncated": h.truncated})
            items.append(item)
            injected_parts.append(h.text)
        injected_text = "\n\n".join(injected_parts)
        back_calls = 0 if r.spent.get("memo_hit") else (1 if not r.degraded or r.hits else 1)
        if r.reason in (REASON_COLD_START, REASON_PLUGIN_DEFERRED, REASON_CIRCUIT_OPEN, REASON_BUSY) and not r.hits:
            back_calls = 0
        return {
            "request_id": request_id, "session_id": session_id, "turn_id": turn_id, "purpose": purpose,
            "items": items, "degraded": bool(r.degraded), "reason": reason,
            # fix：置信度提示透传（启发式；见 recall）
            "confidence_hint": r.confidence_hint, "abstain_suggested": bool(r.abstain_suggested),
            "metrics": {
                "scanned": r.spent.get("candidates_scanned", 0),
                "candidates": r.spent.get("candidates", 0),
                "returned": len(items),
                "token_estimate": r.spent.get("injected_tokens", 0),
                "elapsed_ms": r.spent.get("duration_ms", 0.0),
                "cached": bool(r.spent.get("memo_hit")),
                "backend_calls": back_calls,
            },
            "injected_text": injected_text,
            "spent": dict(r.spent, degraded=r.degraded, degraded_reason=reason),
        }

    # ------------------------------------------------------------------ 会话闸 / 健康
    def observe_session(self, session_id: str, context_tokens: int, log_bytes: int = 0) -> dict[str, Any]:
        """会话体量观察 + 冷启动闸：未确认（或 recall 插件还没恢复）时，一切未封存会话一律 hold、不准自动续跑。"""
        decision = self.sessions.observe(session_id, context_tokens, log_bytes)
        ready = self.cold.confirmed and self.cold.is_active("recall")
        # 冷启动未确认 / recall 未恢复时，对外一律 hold（即使会话已过 168k 硬线、内部已标 archived）。
        # 原实现 `if not ready and not decision.get("archived")` 会被 archived=True 漏过，返回 archive_and_rotate，
        # 与「未确认不自动续跑/不压缩大会话」冲突；这里只改对外决策，内部 SessionSlimGate 标记保留，
        # confirm + recall active 后再 observe 会正常返回 archive_and_rotate / archived=True。
        if not ready:
            decision = dict(decision)
            decision["would_action"] = decision.get("action")
            decision["would_archive"] = bool(decision.get("archived"))
            decision["would_next_session_id"] = decision.get("next_session_id")
            decision["action"] = "hold"
            decision["reason"] = "cold_start_unconfirmed" if not self.cold.confirmed else "cold_start_recovering"
            decision["auto_continue"] = False
            decision["cold_start_blocked"] = True
            # 对外不可执行：archived/next_session_id 只是 would_*（内部状态保留，确认后可归档换新）
            decision["archived"] = False
            decision["next_session_id"] = None
        return decision

    @staticmethod
    def shrink_for_reinjection(messages, **kwargs):
        """重注入前瘦身（纯函数，不改原列表/原消息）；见 memory_v2.coldstart.shrink_for_reinjection。"""
        return shrink_for_reinjection(messages, **kwargs)

    def session_auto_continue_allowed(self, session_id: str) -> bool:
        ready = self.cold.confirmed and self.cold.is_active("recall")
        return bool(ready and self.sessions.allow_auto_continue(session_id))

    def health(self) -> dict[str, Any]:
        """只读健康快照：不占重闸、不触发检索，冷启动期也可调用。"""
        return {
            "ok": True,
            "version": VERSION,
            "test_mode": self.test_mode,
            "state_dir": self.state_dir,
            "cold_start": self.cold.status(),
            "gate": self.gate.snapshot(),
            "circuit": self.breaker.snapshot(),
            "session_gate": self.sessions.snapshot(),
            "store": self.store.stats(),
            "write_lock": self.write_lock.owner() or None,
            "watchdog": self.watchdog.snapshot(),
            "last_recall": self.last_recall,
            "counters": dict(self.counters),
        }

    def reset_circuit(self) -> None:
        self.breaker.reset()


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def _hash_text(text: str) -> str:
    import hashlib
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _truncate_to_tokens(text: str, max_tokens: int, deadline: Optional[Deadline] = None) -> str:
    """二分找最长前缀使 estimate_tokens(prefix + '…') <= max_tokens。"""
    if max_tokens <= 0:
        return ""
    if deadline is not None:
        deadline.check("recall.truncate")
    if estimate_tokens(text, deadline) <= max_tokens:
        return text
    lo, hi = 0, len(text)
    best = ""
    while lo <= hi:
        if deadline is not None:
            deadline.check("recall.truncate")
        mid = (lo + hi) // 2
        cand = text[:mid].rstrip() + "…"
        if estimate_tokens(cand, deadline) <= max_tokens:
            best = cand
            lo = mid + 1
        else:
            hi = mid - 1
    return best


# 别名：契约里叫 MemoryHub
MemoryHub = MemoryEngine
