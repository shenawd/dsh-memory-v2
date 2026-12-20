"""冷启动保护（P0-4）与大会话瘦身闸（P0-5）。

设计原则：
- 每次进程启动 = 一次新 boot。``ColdStartGate`` 初始 confirmed=False，**任何重操作、写入、恢复插件都不会自动发生**；
  只有 owner 显式调用 ``confirm(by=...)`` 后才放行，并且插件按 ``load_next_plugin()`` 一个一个恢复，
  不存在的插件不会被自动拉起，旧会话不会被自动续跑（auto_continue 永远只在显式确认后由会话闸决定）。
- ``SessionSlimGate`` 观察会话上下文 token 与日志字节：超软线告警，超硬线强制归档换新并禁止旧会话自动续跑。
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import random
import shutil
import threading
import time
import uuid
from typing import Any, Iterable, Optional


def _make_persist_lock(path: str):
    """跨进程串行化 coldstart/sessions 的整份 persist；拿不到 FileLock 就退回旧行为。"""
    try:
        from .guards import FileLock
        return FileLock(path + ".lock", lease_s=30.0, heartbeat_interval_s=None,
                        acquire_timeout_s=10.0, verify_on_release=False)
    except Exception:
        return None


def _persist_serialized(fn):
    """在跨进程文件锁内跑 _persist；同一文件只允许一个持锁者读改写。
    调用方可传 _acquire_timeout_s 覆盖等锁时长（observe 热路径用短超时+让位）。"""
    def wrapper(self, *args, **kwargs):
        timeout = kwargs.pop("_acquire_timeout_s", 10.0)
        lock = getattr(self, "_persist_lock", None)
        if lock is not None:
            lock.acquire(op="persist", timeout=timeout)
        try:
            return fn(self, *args, **kwargs)
        finally:
            if lock is not None:
                lock.release()
    return wrapper


# ---------------------------------------------------------------------------
# P0-4 冷启动门
# ---------------------------------------------------------------------------

class ColdStartUnconfirmed(RuntimeError):
    """本进程是新启动的，尚未获得 owner 确认（或要用的插件还没有逐项恢复）。"""


class ColdStartGate:
    #: 恢复顺序：先基础存储，再检索引擎，再压缩/批量任务，最后 embedding（最重）
    DEFAULT_PLUGINS = ("store", "recall", "consolidate", "embedding")

    def __init__(self, path: str, plugins: Optional[tuple[str, ...]] = None) -> None:
        self.path = str(path)
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self._lock = threading.RLock()
        self._persist_lock = _make_persist_lock(self.path)
        self.plugin_order: tuple[str, ...] = tuple(plugins or self.DEFAULT_PLUGINS)
        # fix  修复：boot 的「读 boot_count → +1 → 写回」原先在锁外，
        # 多进程并发 boot 会读到同一份旧值 → boot_count 少计、previous_boot_id 链断
        # （6 进程风暴实测 boot_count 只有 3~4）。整个读改写移进 persist 锁内。
        if self._persist_lock is not None:
            self._persist_lock.acquire(op="boot", timeout=10.0)
        try:
            prev = self._read()
            self.previous_boot_id: Optional[str] = prev.get("boot_id") if isinstance(prev, dict) else None
            self.boot_count: int = int(prev.get("boot_count", 0) or 0) + 1 if isinstance(prev, dict) else 1
            # —— 新 boot：以下全部重置，绝不继承上次的 confirmed ——
            self.boot_id: str = uuid.uuid4().hex
            self.started_at: float = time.time()
            self.confirmed: bool = False
            self.confirmed_by: Optional[str] = None
            self.confirmed_at: Optional[float] = None
            self.plugins: dict[str, str] = {name: "deferred" for name in self.plugin_order}
            # 启动后自动续跑大会话永远关闭；只有确认后才允许会话闸另行判断
            self.auto_continue: bool = False
            self.relaunch_requested: Optional[str] = None
            self._persist_inner()
        finally:
            if self._persist_lock is not None:
                self._persist_lock.release()

    # ---- 持久化 ----
    def _read(self) -> dict[str, Any]:
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return {}

    @_persist_serialized
    def _persist(self) -> None:
        self._persist_inner()

    def _persist_inner(self) -> None:
        """无锁本体：调用方必须已持 _persist_lock（boot 读改写与常规 persist 复用）。"""
        # fix  修复：整份覆写会让「老 boot 的 confirm」把文件里的 boot_count 写小
        # （风暴实测 final 在 2~5 抖动）。锁内取 max，只保计数不回退。
        boot_count = self.boot_count
        try:
            disk = self._read()
            if isinstance(disk, dict):
                boot_count = max(boot_count, int(disk.get("boot_count", 0) or 0))
                self.boot_count = boot_count
        except Exception:
            pass
        data = {
            "boot_id": self.boot_id,
            "boot_count": boot_count,
            "started_at": self.started_at,
            "confirmed": self.confirmed,
            "confirmed_by": self.confirmed_by,
            "confirmed_at": self.confirmed_at,
            "plugins": dict(self.plugins),
            "auto_continue": self.auto_continue,
            "relaunch_requested": self.relaunch_requested,
            "previous_boot_id": self.previous_boot_id,
        }
        tmp = f"{self.path}.tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False, indent=2)
            # fix 修复：多进程同 state（旧 worker 收尾 + 新 worker 启动 / CLI 并发）时，
            # 对方 _read/_persist 会让 os.replace 瞬报 PermissionError(WinError 5) → 整个 boot 崩溃。
            # 短重试后仍失败才上抛。
            last_err: Optional[OSError] = None
            # ⑧ N4 6 进程并发时 50ms 重试窗不够，WinError 5 仍会漏出 → 加大重试窗并加抖
            for attempt in range(120):
                try:
                    os.replace(tmp, self.path)
                    return
                except PermissionError as exc:
                    last_err = exc
                    time.sleep(0.003 + random.random() * 0.006)
            raise last_err  # type: ignore[misc]
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass

    # ---- 状态 / 确认 ----
    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "boot_id": self.boot_id,
                "boot_count": self.boot_count,
                "started_at": self.started_at,
                "confirmed": self.confirmed,
                "confirmed_by": self.confirmed_by,
                "confirmed_at": self.confirmed_at,
                "plugins": dict(self.plugins),
                "plugins_active": [k for k, v in self.plugins.items() if v == "active"],
                "plugins_deferred": [k for k, v in self.plugins.items() if v == "deferred"],
                "auto_continue": self.auto_continue,
                "previous_boot_id": self.previous_boot_id,
            }

    def confirmed_ok(self) -> bool:
        with self._lock:
            return self.confirmed

    def is_active(self, name: str) -> bool:
        with self._lock:
            return self.confirmed and self.plugins.get(name) == "active"

    def require(self, plugin: str = "store") -> None:
        with self._lock:
            if not self.confirmed:
                raise ColdStartUnconfirmed("cold start: waiting for owner confirm_start()")
            if plugin in self.plugins and self.plugins[plugin] != "active":
                raise ColdStartUnconfirmed(f"cold start: plugin '{plugin}' is still deferred; call recover_next_plugin()")
            if plugin not in self.plugins:
                raise ColdStartUnconfirmed(f"cold start: unknown plugin '{plugin}'")

    def confirm(self, by: str = "主人") -> dict[str, Any]:
        """只有owner本人确认才放行（任意 by 不算）；确认后只激活最基础的 store，其余插件仍 deferred。"""
        if str(by) != "主人":
            raise PermissionError(f"cold start: only owner may confirm (got {by!r})")
        with self._lock:
            if not self.confirmed:
                self.confirmed = True
                self.confirmed_by = str(by)
                self.confirmed_at = time.time()
                if "store" in self.plugins:
                    self.plugins["store"] = "active"
                # 确认前不会自动续跑；确认后也只是解除总闸，是否续跑由 SessionSlimGate 决定
                self.auto_continue = False
                self._persist()
            return self.status()

    def load_next_plugin(self) -> Optional[str]:
        """按顺序恢复一个 deferred 插件；全部恢复后调用返回 None。未确认时抛异常。"""
        with self._lock:
            if not self.confirmed:
                raise ColdStartUnconfirmed("cold start: cannot recover plugins before confirm_start()")
            for name in self.plugin_order:
                if self.plugins.get(name) == "deferred":
                    self.plugins[name] = "active"
                    self._persist()
                    return name
            return None

    def recover_all_plugins(self) -> list[str]:
        out: list[str] = []
        while True:
            name = self.load_next_plugin()
            if name is None:
                break
            out.append(name)
        return out

    def request_relaunch(self, session_id: str) -> None:
        """只登记「想续跑哪个会话」，不自动执行；等owner确认后由调用方决定。"""
        with self._lock:
            self.relaunch_requested = session_id
            self._persist()


# ---------------------------------------------------------------------------
# P0-5 大会话瘦身闸
# ---------------------------------------------------------------------------

class SessionSlimGate:
    """阈值触发的会话闸。

    - context_tokens >= soft 且 < hard：action="warn"（建议归档/少注入，仍可继续）
    - context_tokens >= hard 或 log_bytes >= hard_log_bytes：action="archive_and_rotate"，
      旧会话标记 archived、auto_continue=False，给出新的 next_session_id；旧会话不再自动续跑。
    """

    def __init__(
        self,
        path: str,
        soft_context_tokens: int = 80_000,
        hard_context_tokens: int = 120_000,
        hard_log_bytes: int = 100 * 1024 * 1024,
        soft_log_bytes: Optional[int] = None,
    ) -> None:
        self.path = str(path)
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.soft_context_tokens = int(soft_context_tokens)
        self.hard_context_tokens = int(hard_context_tokens)
        self.hard_log_bytes = int(hard_log_bytes)
        self.soft_log_bytes = int(soft_log_bytes if soft_log_bytes is not None else hard_log_bytes * 0.6)
        self._lock = threading.RLock()
        self._persist_lock = _make_persist_lock(self.path)
        self.corrupt_events: list[str] = []
        self._sessions: dict[str, dict[str, Any]] = self._read().get("sessions", {})
        self._fail_closed = bool(self.corrupt_events and "restored_prev" not in self.corrupt_events)
        # fix 修复：observe() 原先每次都全量重写 sessions.json → 写放大随会话数线性退化
        # （实测 3000 会话时单次 observe 从 1.8ms 涨到 37ms）。改为「决策字段变化 / 新会话 /
        # 距上次落盘超过 _persist_interval_s」才落盘；归档/轮转永远立即落盘。
        self._persist_interval_s = 5.0
        self._last_persist_mono = 0.0
        # fix ：observe 决策原先只用本进程内存——多进程下对「别的进程刚归档/更新」的会话
        # 会返回陈旧的 ok/auto_continue=True（实测 B 对 A 已归档会话放行）。改为每次 observe 前
        # 做一次廉价 stat，磁盘签名变了才整份合并（单写者稳态下每次 observe 仅多一次 stat）。
        self._last_disk_sig: Optional[tuple] = None
        # 会话表只增不减的长跑风险：只清「非归档 + 久未出现」的旧会话；archived 永远保留。
        self._max_sessions = 4096
        self._session_ttl_s = 30 * 86400
        self.pruned_sessions = 0
        self._deleted_ids: set[str] = set()
        self._persist_deferred_count = 0
        self._pending_durable_change = False
        # ：sessions.json 主表上限仍是 _max_sessions；超出的最旧 archived 会搬进独立
        # 追加式归档 sessions_archive.jsonl，且其 id 继续保留在 _archived_ids 防复活。
        self.archive_path = os.path.join(os.path.dirname(os.path.abspath(self.path)), "sessions_archive.jsonl")
        self._archived_records: dict[str, dict[str, Any]] = {}
        self._archived_ids: set[str] = set()
        self._pending_spill: dict[str, dict[str, Any]] = {}
        self._archive_sig: Optional[tuple] = None
        self._load_archive_file()
        if self._archived_ids:
            self._sessions = {sid: r for sid, r in self._sessions.items() if sid not in self._archived_ids}

    def _read(self) -> dict[str, Any]:
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if not isinstance(data, dict) or not isinstance(data.get("sessions", {}), dict):
                raise ValueError("bad sessions.json shape")
            return data
        except FileNotFoundError:
            return {}
        except (json.JSONDecodeError, OSError, ValueError):
            # 损坏时不把会话表当空（否则已归档 168k 会话会“复活”成可自动续跑）。
            ts = time.strftime("%Y%m%d-%H%M%S")
            corrupt = self.path + ".corrupt-" + ts
            try:
                os.replace(self.path, corrupt)
                self.corrupt_events.append("moved:" + os.path.basename(corrupt))
            except OSError:
                self.corrupt_events.append("unreadable:" + os.path.basename(self.path))
            prev = self.path + ".prev"
            try:
                with open(prev, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict) and isinstance(data.get("sessions", {}), dict):
                    self.corrupt_events.append("restored_prev")
                    return data
            except (FileNotFoundError, json.JSONDecodeError, OSError, ValueError):
                pass
            return {}

    def _archive_file_sig(self) -> Optional[tuple]:
        try:
            st = os.stat(self.archive_path)
            return (int(st.st_size), int(getattr(st, "st_mtime_ns", 0) or 0))
        except OSError:
            return None

    def _load_archive_file(self) -> None:
        """：加载独立归档（sessions_archive.jsonl）的完整旧归档记录；签名不变时不重读。"""
        sig = self._archive_file_sig()
        if sig is None:
            self._archive_sig = None
            return
        if sig == self._archive_sig:
            return
        recs = dict(self._archived_records)
        ids = set(self._archived_ids)
        try:
            with open(self.archive_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(rec, dict):
                        continue
                    sid = rec.get("session_id")
                    if isinstance(sid, str) and sid:
                        recs[sid] = rec
                        ids.add(sid)
        except OSError:
            return
        self._archived_records = recs
        self._archived_ids = ids
        self._archive_sig = sig

    def _flush_pending_spills(self) -> None:
        """持 persist 锁时追加归档；先于主 sessions.json 替换，确保旧归档 ID 不会静默消失。"""
        if not self._pending_spill:
            return
        recs = list(self._pending_spill.items())
        with open(self.archive_path, "ab") as fh:
            for _sid, rec in recs:
                try:
                    data = json.dumps(rec, ensure_ascii=False).encode("utf-8")
                except UnicodeEncodeError:
                    data = json.dumps(rec, ensure_ascii=True).encode("ascii")
                fh.write(data + b"\n")
            fh.flush()
            os.fsync(fh.fileno())
        for sid, _rec in recs:
            self._pending_spill.pop(sid, None)
        self._archive_sig = self._archive_file_sig()

    @_persist_serialized
    def _persist(self, durable_change: bool = False) -> None:
        tmp = f"{self.path}.tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
        try:
            self._flush_pending_spills()
            self._merge_disk_sessions()
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump({"sessions": self._sessions, "thresholds": self.thresholds()}, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            # 保留上一份好状态，供损坏时恢复（不删原状态）
            # fix ：本次若改变了持久性决策（归档/轮转），.prev 直接复制新文件，否则
            # 损坏恢复 .prev 会把刚归档的 168k 会话复活成 auto_continue。
            if durable_change:
                try:
                    shutil.copyfile(tmp, self.path + ".prev")
                except OSError:
                    pass
            else:
                try:
                    if os.path.exists(self.path):
                        shutil.copyfile(self.path, self.path + ".prev")
                except OSError:
                    pass
            # 同 ColdStartGate：跨进程并发 replace 瞬报 PermissionError → 短重试
            last_err: Optional[OSError] = None
            for attempt in range(120):
                try:
                    os.replace(tmp, self.path)
                    self._last_persist_mono = time.monotonic()
                    self._last_disk_sig = self._disk_sig()  # ：自己的落盘不算「外部变更」
                    return
                except PermissionError as exc:
                    last_err = exc
                    time.sleep(0.003 + random.random() * 0.006)
            raise last_err  # type: ignore[misc]
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass

    @staticmethod
    def _merge_session(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
        """并发更新合并：archived 取 OR、auto_continue 取 AND、计数取 max、next id 取有值的。"""
        newer = a if float(a.get("last_seen_at", 0) or 0) >= float(b.get("last_seen_at", 0) or 0) else b
        out = dict(newer)
        out["session_id"] = a.get("session_id") or b.get("session_id")
        ca = [x for x in (a.get("created_at"), b.get("created_at")) if x is not None]
        if ca:
            out["created_at"] = min(ca)
        archived = bool(a.get("archived") or b.get("archived"))
        out["archived"] = archived
        if archived:
            asrc = a if a.get("archived") else b
            out["archived_at"] = asrc.get("archived_at", out.get("archived_at"))
            out["archive_reason"] = asrc.get("archive_reason", out.get("archive_reason"))
            out["next_session_id"] = a.get("next_session_id") or b.get("next_session_id")
            out["rotations"] = max(int(a.get("rotations", 0) or 0), int(b.get("rotations", 0) or 0))
            out["auto_continue"] = False
        else:
            out["auto_continue"] = bool(a.get("auto_continue", True) and b.get("auto_continue", True))
            out["rotations"] = max(int(a.get("rotations", 0) or 0), int(b.get("rotations", 0) or 0))
            out["next_session_id"] = a.get("next_session_id") or b.get("next_session_id")
        for k in ("max_context_tokens", "max_log_bytes"):
            out[k] = max(int(a.get(k, 0) or 0), int(b.get(k, 0) or 0))
        out["last_seen_at"] = max(float(a.get("last_seen_at", 0) or 0), float(b.get("last_seen_at", 0) or 0))
        return out

    def _merge_disk_sessions(self) -> None:
        """锁内读磁盘上的最新 sessions，和本进程内存状态按 id 合并，避免整份覆盖丢更新。"""
        self._load_archive_file()  # 其他进程刚搬进归档的 id 也要看到，不能从旧主表复活
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            disk = data.get("sessions") if isinstance(data, dict) else None
            if not isinstance(disk, dict):
                return
        except Exception:
            return
        merged: dict[str, Any] = {}
        for sid in set(self._sessions) | set(disk):
            if sid in self._deleted_ids or sid in self._archived_ids:
                continue
            if sid in self._sessions and sid in disk:
                if isinstance(self._sessions[sid], dict) and isinstance(disk[sid], dict):
                    merged[sid] = self._merge_session(self._sessions[sid], disk[sid])
                else:
                    merged[sid] = self._sessions[sid]
            elif sid in self._sessions:
                merged[sid] = self._sessions[sid]
            else:
                merged[sid] = disk[sid]
        self._sessions = merged

    def _disk_sig(self) -> Optional[tuple]:
        try:
            st = os.stat(self.path)
            return (int(st.st_size), int(getattr(st, "st_mtime_ns", 0) or 0))
        except OSError:
            return None

    def _maybe_merge_external(self) -> None:
        """磁盘被别的进程改过（签名变了）才整份合并；调用方须持 self._lock。"""
        sig = self._disk_sig()
        if sig is not None and sig != self._last_disk_sig:
            self._merge_disk_sessions()
            self._last_disk_sig = sig

    def flush(self) -> None:
        """强制落盘（关机前/测试收口用）。：优雅退出改为 3 次×10s 长等锁 + 0.1/0.3s
        退避直到落盘；仍失败则明确抛 RuntimeError，不静默丢。"""
        with self._lock:
            last_err: Optional[BaseException] = None
            for attempt in range(3):
                try:
                    self._persist(durable_change=self._pending_durable_change, _acquire_timeout_s=10.0)
                    self._pending_durable_change = False
                    return
                except Exception as exc:  # noqa: BLE001
                    from .guards import LockTimeout
                    if not isinstance(exc, (LockTimeout, PermissionError, OSError)):
                        raise
                    last_err = exc
                    self._persist_deferred_count += 1
                    if attempt < 2:
                        time.sleep(0.1 if attempt == 0 else 0.3)
            raise RuntimeError(f"SessionSlimGate.flush failed after 3 attempts: {last_err!r}") from last_err

    def thresholds(self) -> dict[str, int]:
        return {
            "soft_context_tokens": self.soft_context_tokens,
            "hard_context_tokens": self.hard_context_tokens,
            "soft_log_bytes": self.soft_log_bytes,
            "hard_log_bytes": self.hard_log_bytes,
        }

    def observe(self, session_id: str, context_tokens: int, log_bytes: int = 0) -> dict[str, Any]:
        """返回决策：action / next_session_id / reason / auto_continue，并按需落盘。"""
        with self._lock:
            now = time.time()
            self._maybe_merge_external()  # ：决策前先对齐磁盘（仅磁盘被他人改过才真合并）
            from_archive = False
            rec = self._sessions.get(session_id)
            if rec is None:
                self._load_archive_file()
                archived_rec = self._archived_records.get(session_id)
                if isinstance(archived_rec, dict):
                    rec = dict(archived_rec)
                    from_archive = True
            if rec is None:
                rec = {
                    "session_id": session_id,
                    "created_at": now,
                    "archived": False,
                    "auto_continue": True,
                    "rotations": 0,
                    "max_context_tokens": 0,
                    "max_log_bytes": 0,
                }
            prev_decision = (bool(rec.get("archived", False)), rec.get("next_session_id"),
                             int(rec.get("rotations", 0)))
            ctx = int(context_tokens)
            logs = int(log_bytes)
            rec["last_seen_at"] = now
            rec["last_context_tokens"] = ctx
            rec["last_log_bytes"] = logs
            rec["max_context_tokens"] = max(int(rec.get("max_context_tokens", 0)), ctx)
            rec["max_log_bytes"] = max(int(rec.get("max_log_bytes", 0)), logs)

            action = "ok"
            reason: Optional[str] = None
            if rec.get("archived"):
                action = "archive_and_rotate" if rec.get("next_session_id") else "archived"
                reason = rec.get("archive_reason") or "already_archived"
                rec["auto_continue"] = False
            elif ctx >= self.hard_context_tokens or logs >= self.hard_log_bytes:
                action = "archive_and_rotate"
                reason = "context_tokens" if ctx >= self.hard_context_tokens else "log_bytes"
                rec["archived"] = True
                rec["archived_at"] = now
                rec["archive_reason"] = reason
                rec["auto_continue"] = False
                rec["rotations"] = int(rec.get("rotations", 0)) + 1
                rec["next_session_id"] = f"{session_id}-r{rec['rotations']}"
            elif ctx >= self.soft_context_tokens or logs >= self.soft_log_bytes:
                action = "warn"
                reason = "context_tokens_soft" if ctx >= self.soft_context_tokens else "log_bytes_soft"
            else:
                rec["auto_continue"] = bool(rec.get("auto_continue", True))
            pruned_now = 0
            if from_archive:
                # 已搬进独立归档：仍返回 archived 决策，但不放回主表、不丢防复活标记
                self._archived_records[session_id] = rec
            else:
                self._sessions[session_id] = rec
                self._deleted_ids.discard(session_id)
                if len(self._sessions) > self._max_sessions:
                    pruned_now = self._prune_sessions(now)
            # fix：只有持久性决策（archived/next_session_id/rotations 变化）立即落盘；
            # 新会话登记与 last_seen/max 计数刷新按 _persist_interval_s 合批——
            # 崩溃最多丢 ≤5s 的 ok/warn 观察记录（这类会话本无可丢失的决策状态），
            # 换来 observe 从 O(全量重写) 降回近似 O(1)（实测唯一会话洪流 1.8ms→37ms 的退化被消除）。
            decision_changed = prev_decision != (bool(rec.get("archived", False)), rec.get("next_session_id"),
                                                 int(rec.get("rotations", 0)))
            persist_deferred = False
            if decision_changed or pruned_now or (time.monotonic() - self._last_persist_mono) >= self._persist_interval_s:
                durable = decision_changed or self._pending_durable_change
                try:
                    # ：observe 热路径短等锁 0.5s，抢不到就让位，避免把每次 observe 拖成秒级。
                    self._persist(durable_change=durable, _acquire_timeout_s=0.5)
                    self._pending_durable_change = False
                except Exception as exc:  # noqa: BLE001
                    # 多进程归档风暴下 sessions.json.lock 抢占失败原先 LockTimeout 直抛给调用方
                    # （worker 整条工具调用失败/子进程崩溃）。改为让位：内存决策继续生效，
                    # 按正常 5s 合批间隔+退避重试，flush 兜底。
                    from .guards import LockTimeout
                    if not isinstance(exc, (LockTimeout, PermissionError, OSError)):
                        raise
                    persist_deferred = True
                    if durable:
                        self._pending_durable_change = True  # 下次成功落盘仍必须把 .prev 更新到含归档的新状态
                    self._persist_deferred_count += 1
                    self._last_persist_mono = time.monotonic()
            return {
                "session_id": session_id,
                "action": action,
                "reason": reason,
                "auto_continue": False if self._fail_closed else bool(rec.get("auto_continue", False)),
                "archived": bool(rec.get("archived", False)),
                "next_session_id": rec.get("next_session_id"),
                "spent": {"context_tokens": ctx, "log_bytes": logs},
                "thresholds": self.thresholds(),
                "fail_closed": self._fail_closed,
                "pruned_sessions": pruned_now,
                "persist_deferred": persist_deferred,
            }

    def _prune_sessions(self, now: float) -> int:
        """有界清理：先清 TTL 过期的非归档、再按 last_seen 最旧逐出非归档；archived 超过
        _max_sessions 时搬进独立 archive（sessions_archive.jsonl），id 仍留 _archived_ids 防复活。
        返回本次清掉的条数；调用方在 _lock 内、且已经加入新 rec。"""
        removed = 0
        # TTL（只对非归档）
        for sid, r in list(self._sessions.items()):
            if sid == getattr(self, "_keep_current", None):
                continue
            if r.get("archived"):
                continue
            last = r.get("last_seen_at", r.get("created_at", 0)) or 0
            if now - float(last) > self._session_ttl_s:
                self._sessions.pop(sid, None)
                self._deleted_ids.add(sid)
                removed += 1
        # 仍超上限：逐出最久未见的非归档
        if len(self._sessions) > self._max_sessions:
            # fix  修复：原先 sorted((sid, r) ...) 按 sid 字典序逐出（实测逐出了次新的
            # a-mid、留下最老的 z-old）。按 last_seen_at 升序才是真正的「最久未见」。
            cand = sorted((r for r in self._sessions.values() if not r.get("archived")),
                          key=lambda r: float(r.get("last_seen_at", r.get("created_at", 0)) or 0))
            for r in cand:
                if len(self._sessions) <= self._max_sessions:
                    break
                sid = r.get("session_id")
                self._sessions.pop(sid, None)
                self._deleted_ids.add(sid)
                removed += 1
        # ：archived 也不能让 sessions.json 无界；超上限时把最旧 archived 搬独立归档，
        # 主表移除但 id/记录继续加载，allow_auto_continue 永远 false，不能复活 auto_continue。
        if len(self._sessions) > self._max_sessions:
            archived_cands = sorted(
                (r for r in self._sessions.values() if r.get("archived")),
                key=lambda r: float(r.get("last_seen_at", r.get("created_at", 0)) or 0))
            for r in archived_cands:
                if len(self._sessions) <= self._max_sessions:
                    break
                sid = r.get("session_id")
                if not isinstance(sid, str) or not sid:
                    continue
                rec = self._sessions.pop(sid, None)
                if rec is None:
                    continue
                self._deleted_ids.add(sid)
                self._pending_spill[sid] = rec
                self._archived_records[sid] = rec
                self._archived_ids.add(sid)
                removed += 1
        self.pruned_sessions += removed
        return removed

    def state(self, session_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            rec = self._sessions.get(session_id)
            if rec is None:
                self._load_archive_file()
                rec = self._archived_records.get(session_id)
            return dict(rec) if rec else None

    def allow_auto_continue(self, session_id: str) -> bool:
        with self._lock:
            if self._fail_closed:
                return False
            self._load_archive_file()
            if session_id in self._archived_ids:
                return False
            rec = self._sessions.get(session_id)
            if rec is None:  # 未登记的新会话不拦；登记过且封存/被禁的才拦
                return True
            return bool(rec.get("auto_continue") and not rec.get("archived"))

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._load_archive_file()
            return {"sessions": len(self._sessions), "thresholds": self.thresholds(),
                    "corrupt_events": list(self.corrupt_events), "fail_closed": self._fail_closed,
                    "pruned_sessions": self.pruned_sessions, "max_sessions": self._max_sessions,
                    "persist_deferred_count": self._persist_deferred_count,
                    "archived_spilled": len(self._archived_ids)}


# ---------------------------------------------------------------------------
# 大会话重注入前瘦身（168k token 测试；与 SessionSlimGate 决策分开）
# ---------------------------------------------------------------------------

def shrink_for_reinjection(messages: Iterable[dict], *, keep_last: int = 4,
                           keep_recent_tool_chars: int = 800,
                           old_tool_placeholder_chars: int = 120) -> list[dict]:
    """重注入前瘦身：返回新列表，不改传入的原消息/原块；支持 content 为 str 或 blocks 列表。

    - 最近 keep_last 条：深拷贝后**原样保留**（content 字符串或 blocks 都不动）。
    - 旧 tool/tool_result 的整条文本、旧 reasoning/thinking 块（含 assistant 消息里的 reasoning 块）：
      压成**不含原文**的占位符（原长度 + sha256 前缀 + msg/block 下标），唯一 marker 不再被注入。
    - 旧普通消息：text 块/字符串 > keep_recent_tool_chars（默认800）→ **只保留开头 ≤800 字前缀** +
      截断说明（v2 夹具把 OLDLONG marker 放在第 1345 字，合规前缀不含 marker；旧普通长消息不许整条重复）。
    - 旧 tool-call 块保留 name，过长的 arguments 才压占位符；短文本块/短 tool-call 保留。
    - 幂等：已瘦身的旧消息有 `_shrunk=True`，再次调用不再包装/膨胀；原对象不修改、不丢原件。
    - old_tool_placeholder_chars 保留兼容参数；实际占位符不含原内容（不依赖前缀长度）。
    """
    msgs = list(messages)
    n = len(msgs)
    cutoff = max(0, n - max(0, int(keep_last)))
    limit = max(0, int(keep_recent_tool_chars))

    def _ph(label: str, text: str, ptr: str) -> str:
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
        return f"[旧{label}已压缩：原 {len(text)} 字，sha256={digest}，指针={ptr}]"

    def _is_thinking(t: str) -> bool:
        return str(t).lower() in ("thinking", "reasoning", "reasoning_content")

    out: list[dict] = []
    for idx, msg in enumerate(msgs):
        m = copy.deepcopy(msg)
        # fix 修复：非 dict 元素（str/int/None）原先直接 AttributeError 崩掉整次调用；
        # 改为原样透传（深拷贝），不拦截上层流水。
        if not isinstance(m, dict):
            out.append(m)
            continue
        content = m.get("content", "")
        role = str(m.get("role", "user")).lower()
        if idx >= cutoff:
            out.append(m)  # 最近 K 条原样保留（深拷贝，不改原对象）
            continue
        if m.get("_shrunk"):
            out.append(m)
            continue
        changed = False
        if isinstance(content, str):
            if role in ("tool", "tool_result"):
                m["content"] = _ph("tool输出", content, f"msg#{idx}")
                changed = True
            elif role in ("thinking", "reasoning"):
                m["content"] = _ph("reasoning", content, f"msg#{idx}")
                changed = True
            elif len(content) > limit:
                m["content"] = content[:limit] + f"…[旧消息截断：原 {len(content)} 字]"
                changed = True
        elif isinstance(content, list):
            blocks = []
            for j, block in enumerate(content):
                if not isinstance(block, dict):
                    blocks.append(block)
                    continue
                b = dict(block)
                bt = str(b.get("type", "")).lower()
                ptr = f"msg#{idx}.block#{j}"
                txt = b.get("text")
                if isinstance(txt, str):
                    if role in ("tool", "tool_result") or bt in ("tool_result", "tool-result", "tool"):
                        b["text"] = _ph("tool输出", txt, ptr)
                        changed = True
                    elif _is_thinking(bt):
                        b["text"] = _ph("reasoning", txt, ptr)
                        changed = True
                    elif len(txt) > limit:
                        b["text"] = txt[:limit] + f"…[旧消息截断：原 {len(txt)} 字]"
                        changed = True
                else:
                    if bt in ("tool-call", "tool_use"):
                        for key in ("arguments", "args", "input"):
                            v = b.get(key)
                            if isinstance(v, str) and len(v) > limit:
                                b[key] = _ph("tool-call参数", v, f"{ptr}.{key}")
                                changed = True
                    for key in ("thinking", "reasoning", "reasoning_content"):
                        v = b.get(key)
                        if isinstance(v, str) and v:
                            b[key] = _ph("reasoning", v, f"{ptr}.{key}")
                            changed = True
                blocks.append(b)
            if changed:
                m["content"] = blocks
        else:
            s = json.dumps(content, ensure_ascii=False)
            if role in ("tool", "tool_result") or len(s) > limit:
                m["content"] = _ph("块", s, f"msg#{idx}")
                changed = True
        if changed:
            m["_shrunk"] = True
        out.append(m)
    return out
