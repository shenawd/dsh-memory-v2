"""memory_v2 护栏：单通道闸 / 可回收文件锁 / 超时截止 / 熔断 / 看门狗心跳。

全部只用 Python 标准库。设计目标不是「跑得最快」，而是**出故障时一定能退出来并如实降级**：
- FileLock：写锁文件内含 pid + token + heartbeat；心跳线程定期续租；死 PID 或心跳过期的锁可被原子回收。
- HeavyGate：线程锁 + FileLock 双层单通道，同一时刻只放一个重记忆任务进入；等不到抛 GateBusy。
- CircuitBreaker：连续失败/超时达到阈值即打开；冷却期后只放一个半开探测；也可被后台手动 pause。
- Deadline：合作式截止时间；耗时长的循环必须在每个检查点调用 check()，到点抛 DeadlineExceeded。
- Watchdog：只做内存心跳记账（不启线程），供 health() 判断是否有任务长时间无进展。
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Optional


# ---------------------------------------------------------------------------
# 文件锁（P0-6）
# ---------------------------------------------------------------------------

class LockTimeout(RuntimeError):
    """在给定等待时间内拿不到锁（锁仍被活进程持有且心跳新鲜）。"""


def _win_pid_alive(pid: int) -> Optional[bool]:
    """Windows 真判活：OpenProcess + GetExitCodeProcess==STILL_ACTIVE(259)。

    不用 os.kill(pid, 0)：Windows 上它会 OpenProcess 后 TerminateProcess，对「已退出但句柄还开着」的子进程
    仍可能返回成功，导致崩溃残留锁被误判成活锁（maintenance真子进程崩溃复现过）。
    """
    try:
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        k32.GetExitCodeProcess.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        h = k32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not h:
            err = ctypes.get_last_error()
            # fix：ACCESS_DENIED(5) = 存在但无权查询 → 当活锁，不能误回收；只有 PID 不存在才 False
            return True if err == 5 else False
        code = wintypes.DWORD(0)
        ok = k32.GetExitCodeProcess(h, ctypes.byref(code))
        k32.CloseHandle(h)
        if not ok:
            return None
        return code.value == 259  # STILL_ACTIVE
    except Exception:
        return None


def _pid_alive(pid: Any) -> bool:
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if os.name == "nt":
        ans = _win_pid_alive(pid)
        if ans is not None:
            return ans
        # fix：ctypes 判活不可用时保守当活锁（等租约过期再回收）；Windows os.kill(pid,0) 有副作用
        return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _read_text_shared(path: str) -> str:
    """只读打开文件；Windows 下显式带 FILE_SHARE_DELETE，避免读锁元数据挡住写方 os.remove/os.replace。

    2026-12-20 soak 事故根因：采样线程 health()→write_lock.owner() 用普通 open() 读 write.lock，
    正好撞上 remember() 释放时 os.remove(write.lock) → PermissionError(13)，锁文件残留、后续只能等 30s TTL。
    """
    if os.name != "nt":
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read()
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create = k32.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    read = k32.ReadFile
    read.argtypes = [wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
                     ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID]
    read.restype = wintypes.BOOL
    close = k32.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL
    GENERIC_READ = 0x80000000
    FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_SHARE_DELETE = 1, 2, 4
    OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL = 3, 0x80
    handle = create(path, GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    None, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, None)
    if handle in (None, 0, wintypes.HANDLE(-1).value):
        err = ctypes.get_last_error()
        raise OSError(err, f"CreateFileW failed: {err}")
    try:
        chunks: list[bytes] = []
        buf = ctypes.create_string_buffer(65536)
        got = wintypes.DWORD(0)
        while True:
            ok = read(handle, buf, len(buf), ctypes.byref(got), None)
            if not ok:
                raise OSError(ctypes.get_last_error(), "ReadFile failed")
            if got.value == 0:
                break
            chunks.append(buf.raw[: got.value])
            if got.value < len(buf):
                break
        return b"".join(chunks).decode("utf-8")
    finally:
        close(handle)


#: 本进程内当前真正持有的锁路径（防止同进程另一个 FileLock 实例把活锁当孤儿回收）
_HELD_LOCK = threading.Lock()
_HELD_PATHS: set[str] = set()


class FileLock:
    """带 PID + 心跳 + 租约的跨进程文件锁（崩溃后不死锁）。

    - 获取：os.open(O_CREAT | O_EXCL) 原子创建；写入 pid/token/op/heartbeat。
    - 续租：后台线程每 heartbeat_interval_s 原子替换锁文件刷新 heartbeat。
    - 回收：锁持有者 PID 已死，或 heartbeat 超过 lease_s 未刷新 -> 把旧锁 rename 到 .stale.* 再删除重试。
    - 释放：只删除 token 属于自己的锁，不会误删已收回重建的别人的锁。
    """

    def __init__(
        self,
        path: str,
        lease_s: float = 5.0,
        acquire_timeout_s: float = 0.2,
        poll_s: float = 0.02,
        heartbeat_interval_s: Optional[float] = None,
        verify_on_release: bool = True,
    ) -> None:
        self.path = str(path)
        self.lease_s = float(lease_s)
        self.acquire_timeout_s = float(acquire_timeout_s)
        self.poll_s = float(poll_s)
        # False = 释放时不再先读锁文件核对 token（Windows 刚创建的锁文件立刻读可能被安全扫描拖 5-8ms）；
        # 适用于短持锁的 write_lock（租约 30s，持锁 ms 级）。重闸等长持锁保持 True。
        self.verify_on_release = bool(verify_on_release)
        # None = 不启后台心跳线程（短持锁场景，如单条 remember；靠 30s 租约 + 死 PID 回收；长持锁请周期调 refresh()）
        self.heartbeat_interval_s = float(heartbeat_interval_s) if heartbeat_interval_s is not None else None
        parent = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(parent, exist_ok=True)
        self._held_token: Optional[str] = None
        self._acquired_mono: Optional[float] = None  # 获取时刻（单调钟）；release 判断是否还在租约内
        self._stop: Optional[threading.Event] = None
        self._thread: Optional[threading.Thread] = None
        self._local = threading.RLock()

    # ---- 读写锁文件 ----
    def _read_meta(self) -> dict[str, Any]:
        # 热路径用普通 open（实测 ~0.2ms；ctypes 带 FILE_SHARE_DELETE 的 CreateFileW 在这台机 ~7ms，反而成瓶颈）。
        # 与 release 的 os.remove 相撞由「8×5ms 短重试 + .released 标记孤儿回收」兜底。
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError, OSError, UnicodeDecodeError, ValueError):
            return {}

    def _write_atomic(self, meta: dict[str, Any]) -> None:
        tmp = f"{self.path}.tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(meta, fh, ensure_ascii=False)
            os.replace(tmp, self.path)
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass

    def _unlink_stale(self, expected_token: Optional[str] = None) -> bool:
        stale = f"{self.path}.stale.{uuid.uuid4().hex[:8]}"
        try:
            os.replace(self.path, stale)
        except FileNotFoundError:
            return True
        except OSError:
            return False
        if expected_token is not None:
            # 防「两个进程同时判过期」把别人刚建的新锁搬走删掉：搬完再对一次 token。
            moved_token = None
            try:
                with open(stale, "r", encoding="utf-8") as fh:
                    moved_token = json.load(fh).get("token")
            except Exception:
                moved_token = None
            if moved_token != expected_token:
                # 搬错了（搬走的是新锁）→ 尽量放回去，绝不删掉它；放不回就留作 .stale 证据，不删。
                try:
                    if not os.path.exists(self.path):
                        os.replace(stale, self.path)
                except OSError:
                    pass
                return False
        try:
            os.remove(stale)
        except OSError:
            pass
        return True

    def _reclaim_if_stale(self) -> bool:
        """锁文件不存在或已死/过期时返回 True（调用方应立即重试创建）。"""
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            return True
        meta = self._read_meta()
        if not meta:
            # 可能是另一个进程刚 O_EXCL 创建还没写完 meta：只有文件本身也旧了才当残留
            if time.time() - st.st_mtime > max(self.lease_s, 1.0):
                return self._unlink_stale()
            return False
        hb = meta.get("heartbeat", meta.get("heartbeat_at"))
        try:
            hb = float(hb if hb is not None else meta.get("acquired_at", 0.0))
        except (TypeError, ValueError):
            hb = 0.0
        dead = not _pid_alive(meta.get("pid"))
        expired = (time.time() - hb) > self.lease_s
        if dead or expired:
            return self._unlink_stale(meta.get("token"))
        # 本进程遗留的孤儿锁：owner pid 是自己、当前实例没持锁、本进程也没有任何实例持这把锁
        # （例如此前 release 的 os.remove 撞上并发读失败）→ 立即原子回收，不等 30s 租约过期
        try:
            same_proc = int(meta.get("pid")) == os.getpid()
        except (TypeError, ValueError):
            same_proc = False
        if same_proc and self._held_token is None:
            with _HELD_LOCK:
                held_elsewhere = self.path in _HELD_PATHS
            if not held_elsewhere:
                # ① release 删除失败时会留下 .released 标记（token 对得上 = 确实是已释放的孤儿锁）→ 立即回收
                #    （手工写入的 pid=自己、心跳新鲜的「活锁」没有这个标记，不会被误抢）
                try:
                    with open(self.path + ".released", "r", encoding="utf-8") as fh:
                        marker = fh.read().strip()
                except (OSError, UnicodeDecodeError):
                    marker = ""
                if marker and marker == str(meta.get("token")):
                    return self._unlink_stale(meta.get("token"))
                # ② 无标记、但心跳已停 >1s 的同进程无主锁 → 也按孤儿回收，不必等满 30s TTL
                if (time.time() - hb) > 1.0:
                    return self._unlink_stale(meta.get("token"))
        return False

    # ---- 获取 / 续租 / 释放 ----
    def acquire(self, op: str = "write", timeout: Optional[float] = None) -> dict[str, Any]:
        self._local.acquire()
        try:
            if self._held_token is not None:
                raise RuntimeError("FileLock is not re-entrant and is already held by this object")
            deadline = time.monotonic() + (self.acquire_timeout_s if timeout is None else max(0.0, float(timeout)))
            permission_missing = 0
            while True:
                token = uuid.uuid4().hex
                now = time.time()
                meta = {
                    "pid": os.getpid(),
                    "token": token,
                    "op": op,
                    "owner": op,
                    "acquired_at": now,
                    "started_at": now,
                    "heartbeat": now,
                    "heartbeat_at": now,
                    "ttl_ms": int(self.lease_s * 1000),
                    "host": socket.gethostname(),
                }
                try:
                    fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                    try:
                        os.write(fd, json.dumps(meta, ensure_ascii=False).encode("utf-8"))
                    finally:
                        os.close(fd)
                    self._held_token = token
                    self._acquired_mono = time.monotonic()
                    with _HELD_LOCK:
                        _HELD_PATHS.add(self.path)
                    if self.heartbeat_interval_s is not None:
                        try:
                            self._start_heartbeat()
                        except Exception:
                            self._held_token = None
                            self._acquired_mono = None
                            with _HELD_LOCK:
                                _HELD_PATHS.discard(self.path)
                            try:
                                os.remove(self.path)
                            except OSError:
                                pass
                            raise
                    try:
                        os.remove(self.path + ".released")  # 清掉上一位owner留下的孤儿标记
                    except OSError:
                        pass
                    return meta
                except FileExistsError:
                    permission_missing = 0
                    pass
                except PermissionError:
                    # fix 修复：Windows 跨进程并发时，对方 release()/心跳 _write_atomic 的
                    # os.replace/os.remove 会让本进程 O_EXCL 打开瞬报 PermissionError(13)
                    # （删除挂起/共享冲突），原先只捕获 FileExistsError → 异常穿透直接崩写者。
                    # 与「文件存在但忙」等价：走同一套 stale 回收 + 截止等待逻辑。
                    # fix ：若锁文件根本不存在却一直 PermissionError（目录不可写/ACL），
                    # _reclaim_if_stale 会返回 True 导致无 sleep 死循环 → 连续 3 次直接 LockTimeout。
                    if not os.path.exists(self.path):
                        permission_missing += 1
                        if permission_missing >= 3:
                            raise LockTimeout("lock file cannot be created (permission denied)")
                    else:
                        permission_missing = 0
                    pass
                if self._reclaim_if_stale():
                    continue
                if time.monotonic() >= deadline:
                    owner = self.owner()
                    raise LockTimeout(
                        f"lock busy: {self.path} owner_pid={owner.get('pid')} op={owner.get('op')} "
                        f"heartbeat_age_ms={int((time.time() - float(owner.get('heartbeat', 0) or 0)) * 1000)}"
                    )
                time.sleep(self.poll_s)
        finally:
            self._local.release()

    def _start_heartbeat(self) -> None:
        self._stop = threading.Event()
        interval = self.heartbeat_interval_s

        def beat() -> None:
            while self._stop is not None and not self._stop.wait(interval):
                try:
                    cur = self._read_meta()
                    if cur.get("token") != self._held_token:
                        break
                    now_hb = time.time()
                    cur["heartbeat"] = now_hb
                    cur["heartbeat_at"] = now_hb
                    self._write_atomic(cur)
                except Exception:
                    break

        self._thread = threading.Thread(target=beat, name="memv2-lock-heartbeat", daemon=True)
        self._thread.start()

    def release(self) -> None:
        self._local.acquire()
        token: Optional[str] = None
        try:
            stop, thread = self._stop, self._thread
            if stop is not None:
                stop.set()
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=1.0)
            self._stop, self._thread = None, None
            token, self._held_token = self._held_token, None
            acquired_mono = self._acquired_mono
            self._acquired_mono = None
            if token is None:
                return
            # Windows 上并发读者可能短暂挡住删除：短重试，且释放失败绝不向调用方抛异常。
            # 若重试后仍删不掉：留下 <lock>.released（内容=token）标记，下一次 acquire 凭标记立即回收孤儿锁。
            removed_ok = False
            for attempt in range(8):
                if self.verify_on_release:
                    cur = self._read_meta()
                    if cur.get("token") != token:
                        removed_ok = True  # 锁文件已不是我们的（已被回收重建/删除），无需再删
                        break
                else:
                    # fix 修复（verify_on_release=False 的盲删竞态）：持锁超过租约后，
                    # 别人可能已按「心跳过期」合法回收并重建新锁；盲删会删掉别人的活锁 → 双写者并行。
                    # 租约内（无人有权回收）保持盲删快路径；超租约补一次 best-effort token 核对。
                    if acquired_mono is not None and (time.monotonic() - acquired_mono) >= self.lease_s:
                        cur = self._read_meta()
                        if cur and cur.get("token") not in (None, token):
                            removed_ok = True  # 已是别人的锁，绝不删
                            break
                try:
                    os.remove(self.path)
                    removed_ok = True
                    break
                except FileNotFoundError:
                    removed_ok = True
                    break
                except OSError:
                    if attempt == 7:
                        break
                    time.sleep(0.005)
            if removed_ok:
                try:
                    os.remove(self.path + ".released")
                except OSError:
                    pass
            else:
                try:
                    with open(self.path + ".released", "w", encoding="utf-8") as fh:
                        fh.write(token)
                except OSError:
                    pass
        finally:
            if token is not None:
                with _HELD_LOCK:
                    _HELD_PATHS.discard(self.path)
            self._local.release()

    def refresh(self) -> bool:
        """刷新锁心跳（不启线程）：长持锁的循环（如大批量写）应每隔若干项调用一次。"""
        token = self._held_token
        if token is None:
            return False
        cur = self._read_meta()
        if cur.get("token") != token:
            return False
        now = time.time()
        cur["heartbeat"] = now
        cur["heartbeat_at"] = now
        try:
            self._write_atomic(cur)
            return True
        except OSError:
            return False

    def owner(self) -> dict[str, Any]:
        # 对外查询（health/诊断）用带 FILE_SHARE_DELETE 的读：并行高频查 owner 时不会挡住持锁方释放删除。
        # 内部热路径（acquire/release）不调它；owner() 本身在 Windows 上约 7ms/次，仅用于低频查询。
        try:
            data = json.loads(_read_text_shared(self.path))
            return data if isinstance(data, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError, OSError, UnicodeDecodeError, ValueError):
            return {}

    def __enter__(self) -> "FileLock":
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


# ---------------------------------------------------------------------------
# 单通道闸（P0-1）
# ---------------------------------------------------------------------------

class GateBusy(RuntimeError):
    """单通道闸被另一个重活占着，且等待超时。调用方应返回降级结果。"""


class HeavyGate:
    """只允许一个重记忆任务（全量检索/压缩/批量写入/embedding）运行的闸。

    同进程线程：threading.Lock（非阻塞/带超时）。
    跨进程：FileLock（pid + 心跳 + 租约，死锁可回收）。
    """

    def __init__(self, state_dir: str, wait_ms: float = 0.0, lease_s: float = 30.0,
                 heartbeat_interval_s: Optional[float] = 5.0) -> None:
        self.state_dir = str(state_dir)
        os.makedirs(self.state_dir, exist_ok=True)
        self.wait_ms = float(wait_ms)
        self.lock = FileLock(
            os.path.join(self.state_dir, "heavy.gate.lock"),
            lease_s=lease_s,
            acquire_timeout_s=0.02,
            heartbeat_interval_s=heartbeat_interval_s,
        )
        self._tlock = threading.Lock()
        self.entries = 0
        self.busy_rejects = 0
        self._active = 0

    @contextmanager
    def slot(self, op: str, wait_ms: Optional[float] = None) -> Iterator[dict[str, Any]]:
        wait = float(self.wait_ms if wait_ms is None else wait_ms)
        got = self._tlock.acquire(timeout=wait / 1000.0)
        if not got:
            self.busy_rejects += 1
            raise GateBusy(f"heavy gate busy (thread): op={op} active={self._active}")
        try:
            try:
                meta = self.lock.acquire(op=op, timeout=wait / 1000.0)
            except LockTimeout as exc:
                self.busy_rejects += 1
                raise GateBusy(f"heavy gate busy (cross-process): op={op}; {exc}") from None
            self.entries += 1
            self._active += 1
            try:
                yield meta
            finally:
                self._active -= 1
                self.lock.release()
        finally:
            self._tlock.release()

    def snapshot(self) -> dict[str, Any]:
        owner = self.lock.owner()
        return {
            "active_in_process": self._active,
            "entries": self.entries,
            "busy_rejects": self.busy_rejects,
            "lock_owner": owner or None,
            "waiting_ms_default": self.wait_ms,
        }


# ---------------------------------------------------------------------------
# 超时 / 熔断（P0-3）
# ---------------------------------------------------------------------------

class DeadlineExceeded(RuntimeError):
    """合作式截止时间已到；调用方捕获后返回降级结果并记熔断失败。"""


class Deadline:
    """基于单调时钟的截止时间；循环里每个检查点调用 check()。"""

    def __init__(self, budget_ms: float) -> None:
        self.budget_ms = float(budget_ms)
        self._start = time.monotonic()

    def elapsed_ms(self) -> float:
        return (time.monotonic() - self._start) * 1000.0

    def remaining_ms(self) -> float:
        return self.budget_ms - self.elapsed_ms()

    def check(self, what: str = "operation") -> None:
        if self.remaining_ms() <= 0:
            raise DeadlineExceeded(f"{what} exceeded time budget ({self.budget_ms} ms)")


class CircuitBreaker:
    """连续超时/失败 -> 打开（直接降级）；冷却期到 -> 只放一个半开探测。"""

    def __init__(self, failure_threshold: int = 3, recovery_timeout_s: float = 60.0,
                 name: str = "heavy") -> None:
        self.name = name
        self.failure_threshold = int(failure_threshold)
        self.recovery_timeout_s = float(recovery_timeout_s)
        self._failures = 0
        self._opened_at: Optional[float] = None
        self._probe_inflight = False
        self._paused = False
        self.total_failures = 0
        self.trips = 0
        self.paused_reason: Optional[str] = None
        self._lock = threading.RLock()  # snapshot() 会在持锁时再调 state()

    def state(self) -> str:
        with self._lock:
            if self._paused:
                return "open"
            if self._opened_at is None:
                return "closed"
            if time.monotonic() - self._opened_at >= self.recovery_timeout_s:
                return "half_open"
            return "open"

    def allow(self) -> bool:
        """closed 放行；open 拒绝；half_open 只放行**一个**探测（成功后 record_success 闭合）。"""
        with self._lock:
            st = self.state()
            if st == "closed":
                return True
            if st == "open":
                return False
            # half_open：只放一个，放出去后直到 record_success / record_failure / release_probe 才再放
            if self._probe_inflight:
                return False
            self._probe_inflight = True
            return True

    def release_probe(self) -> None:
        """半开探测没能真正执行（如重闸被别人占着/同轮缓存命中）：归还探测名额，不算成功也不算失败。"""
        with self._lock:
            self._probe_inflight = False

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None
            self._probe_inflight = False
            self.paused_reason = None

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            self.total_failures += 1
            self._probe_inflight = False
            if self._opened_at is None:
                if self._failures >= self.failure_threshold:
                    self.trips += 1
                    self._opened_at = time.monotonic()
            else:
                # 半开探测失败 / 打开期间再失败：重新计算冷却窗口（不重复计 trips）
                self._opened_at = time.monotonic()

    def pause(self, reason: str = "manual") -> None:
        """后台自动暂停 / 人工暂停：直到 reset() 前一律 allow()==False（不篡改冷却参数）。"""
        with self._lock:
            if self._opened_at is None:
                self.trips += 1
                self._opened_at = time.monotonic()
            self._failures = max(self._failures, self.failure_threshold)
            self._paused = True
            self._probe_inflight = False
            self.paused_reason = reason

    def reset(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None
            self._probe_inflight = False
            self._paused = False
            self.paused_reason = None

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            opened_age = None if self._opened_at is None else round(time.monotonic() - self._opened_at, 3)
            return {
                "name": self.name,
                "state": self.state(),
                "failures": self._failures,
                "failure_threshold": self.failure_threshold,
                "recovery_timeout_s": self.recovery_timeout_s,
                "opened_age_s": opened_age,
                "total_failures": self.total_failures,
                "trips": self.trips,
                "paused_reason": self.paused_reason,
            }


class Watchdog:
    """轻量心跳登记簿：health() 用它判断谁多久没进展了（stale）。不启线程、不占 CPU。"""

    def __init__(self, stale_after_s: float = 30.0) -> None:
        self.stale_after_s = float(stale_after_s)
        self._beats: dict[str, float] = {}
        self._lock = threading.Lock()

    def beat(self, task: str) -> None:
        with self._lock:
            self._beats[task] = time.monotonic()

    def snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            items = {
                k: {"idle_s": round(now - v, 3), "stale": (now - v) > self.stale_after_s}
                for k, v in self._beats.items()
            }
        return {"stale_after_s": self.stale_after_s, "tasks": items, "any_stale": any(v["stale"] for v in items.values())}
