"""memory_v2 data model + local JSONL store.

关键原则（继承 12-18 记忆总地图共识）：
- 正文只住一处：``bodies.jsonl`` 每个 id 一份 text；``index.jsonl`` 只放 MemoryItem 门牌（id/title/pointer/tags…），
  检索阶段只碰门牌，命中后才去 bodies 取正文。
- 写错不撕：新记录可以用 supersedes 指旧 id，旧记录只改 status='superseded'，不删除。
- 稳定 ID：调用方没给 id 时生成 ``mem-YYYYMMDD-<16位hex>``，生成后不再变。

字段对齐《架构契约-v0.1》MemoryItem：
id, kind, title, home, pointer, source, importance, confidence, retention,
status, supersedes, tags, created_at, updated_at
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import threading
import time
import uuid
import base64
from datetime import datetime, timezone
from typing import Any, Optional

VALID_KINDS = ("fact", "experience", "rule", "preference", "episode", "reasoning")
VALID_STATUS = ("active", "superseded", "retired", "needs_review")
VALID_RETENTION = ("permanent", "long", "normal")
SCHEMA_VERSION = 1


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _jsonl_bytes(rec: dict[str, Any]) -> bytes:
    """JSONL 一律写二进制 UTF-8 + LF（行尾不随平台变 CRLF）；孤立代理字符回退 ASCII 转义。"""
    try:
        return (json.dumps(rec, ensure_ascii=False) + "\n").encode("utf-8")
    except UnicodeEncodeError:
        return (json.dumps(rec, ensure_ascii=True) + "\n").encode("ascii")


def _short_title(text: str, limit: int = 48) -> str:
    one_line = " ".join((text or "").split())
    if len(one_line) <= limit:
        return one_line
    return one_line[: limit - 1] + "…"


def _coerce_tags(tags: Any) -> list[str]:
    if tags is None:
        return []
    if isinstance(tags, str):
        return [tags]
    if isinstance(tags, (list, tuple, set, frozenset)):
        return [t if isinstance(t, str) else str(t) for t in tags]
    return [str(tags)]


def _coerce_unit_float(v: Any, default: float) -> float:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return max(0.0, min(1.0, f))


def normalize_item(item: Any) -> Optional[tuple[dict[str, Any], bool]]:
    """把磁盘一行门牌归一化；无可救返回 None（调用方记 malformed）。防坏字段类型让 recall 永久报错。"""
    if not isinstance(item, dict) or "id" not in item:
        return None
    changed = False
    iid = item["id"]
    if not isinstance(iid, str):
        if isinstance(iid, bool) or not isinstance(iid, (int, float)):
            return None
        item["id"] = str(iid)
        changed = True
        iid = item["id"]
    title = item.get("title")
    if title is None:
        item["title"] = ""
        changed = True
    elif not isinstance(title, str):
        item["title"] = str(title)
        changed = True
    status_was_missing = item.get("status") in (None, "")
    for key in ("kind", "status", "retention"):
        if not isinstance(item.get(key), str):
            item[key] = str(item.get(key) or "")
            changed = True
    if item.get("status") not in VALID_STATUS:
        # 缺键/空值 = 旧格式记录，默认 active；写了但值非法才隔离为 needs_review。
        item["status"] = "active" if status_was_missing else "needs_review"
        changed = True
    if item.get("kind") not in VALID_KINDS:
        # 未知 kind 不应让 tokens(ptr) 或过滤崩；归一成 fact（保原文在 title/body）
        item["kind"] = "fact"
        changed = True
    if item.get("retention") not in VALID_RETENTION:
        item["retention"] = "normal"
        changed = True
    tags = item.get("tags")
    if not (isinstance(tags, list) and all(isinstance(t, str) for t in tags)):
        item["tags"] = _coerce_tags(tags)
        changed = True
    for key, default in (("importance", 0.5), ("confidence", 0.8)):
        v = item.get(key, default)
        f = _coerce_unit_float(v, default)
        if (isinstance(v, bool) or not isinstance(v, (int, float))
                or (isinstance(v, float) and not math.isfinite(v))):
            changed = True
        item[key] = f
    if not isinstance(item.get("supersedes"), list):
        item["supersedes"] = []
        changed = True
    return item, changed


class MemoryStore:
    """本地门牌 + 正文两份 JSONL 的薄存储；不读写任何线上文件。"""

    def __init__(self, state_dir: str) -> None:
        self.state_dir = os.path.abspath(str(state_dir))
        os.makedirs(self.state_dir, exist_ok=True)
        self.index_path = os.path.join(self.state_dir, "index.jsonl")
        self.bodies_path = os.path.join(self.state_dir, "bodies.jsonl")
        self.schema_path = os.path.join(self.state_dir, "schema.json")
        self._lock = threading.RLock()
        self._items: dict[str, dict[str, Any]] = {}
        self._order: list[str] = []
        self._bodies: dict[str, str] = {}
        self.malformed_lines = 0
        self.quarantine_lines = 0
        self.repaired_partial_lines = 0
        self.utf8_error_lines = 0
        self.normalized_lines = 0
        self.deferred_partial_seals = 0
        self.quarantine_new = 0
        self._quarantine_keys: set[str] = set()
        self._quarantine_keys_loaded = False
        self._sealed_sizes: dict[str, tuple[int, int, int]] = {}
        self.dirty = False  # 是否有已 flush 到 OS、但尚未 fsync 的追加写入（批提交/合并 fsync）
        self._ensure_schema()
        self._load()

    # ---- 读取 ----
    def _ensure_schema(self) -> None:
        """独立 schema 文件：旧 state 无文件按 schema=1 兼容创建；未来更高版本 fail-closed。"""
        if os.path.exists(self.schema_path):
            try:
                with open(self.schema_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                v = data.get("schema") if isinstance(data, dict) else None
                if not isinstance(v, int) or isinstance(v, bool) or v < 1:
                    raise ValueError("bad schema value")
                if v > SCHEMA_VERSION:
                    raise RuntimeError(f"unsupported memory_v2 state schema {v} (this build supports {SCHEMA_VERSION})")
                self.schema = data
                return
            except RuntimeError:
                raise
            except Exception as exc:
                raise RuntimeError("memory_v2 schema.json is corrupt; refusing to open state: " + str(exc))
        self.schema = {"schema": SCHEMA_VERSION, "store": "memory_v2", "created_at": utc_now_iso()}
        tmp = self.schema_path + f".tmp.{os.getpid()}"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self.schema, fh, ensure_ascii=False)
                fh.flush()
                os.fsync(fh.fileno())
            # fix  修复：并发首 boot 时两个进程同时 os.replace(schema.json) 会瞬报
            # PermissionError(WinError 5) → 直接崩（6 进程风暴实测 2/6 崩）。与其它 persist
            # 一样短重试；重试前先 re-read——若对方已建好且版本可读，直接用对方的。
            last_err: Optional[OSError] = None
            for _attempt in range(60):
                try:
                    os.replace(tmp, self.schema_path)
                    return
                except PermissionError as exc:
                    last_err = exc
                    time.sleep(0.003)
                    if os.path.exists(self.schema_path):
                        try:
                            with open(self.schema_path, "r", encoding="utf-8") as fh:
                                data = json.load(fh)
                            v = data.get("schema") if isinstance(data, dict) else None
                            if isinstance(v, int) and not isinstance(v, bool) and 1 <= v <= SCHEMA_VERSION:
                                self.schema = data
                                return  # 对方已建好同版本 schema，复用
                        except Exception:
                            pass
            raise last_err  # type: ignore[misc]
        finally:
            #  boot10：复用别人已建好的 schema 时，自己的 .tmp.<pid> 也必须清掉，
            # 否则并发首 boot 会在 state 目录留下合法副本 tmp（不是丢数据但污染目录/门禁）。
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass
    def _quarantine(self, source: str, raw_line: bytes, reason: str) -> None:
        """把坏行原样存进 quarantine.jsonl（base64）；不改/不删原文件里的坏行。
        按 (source, 原始字节) 指纹去重，避免每次打开都把同一坏行再追加一遍（quarantine 无界增长）。"""
        key = hashlib.sha256(source.encode("utf-8") + b"\x00" + raw_line).hexdigest()
        try:
            qpath = os.path.join(self.state_dir, "quarantine.jsonl")
            if not self._quarantine_keys_loaded:
                self._quarantine_keys_loaded = True
                try:
                    with open(qpath, "r", encoding="utf-8") as fh:
                        for line in fh:
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                rec = json.loads(line)
                                k = rec.get("key")
                                if not k:
                                    k = hashlib.sha256(str(rec.get("source", "")).encode("utf-8") + b"\x00"
                                                       + base64.b64decode(rec.get("raw_b64", ""))).hexdigest()
                                self._quarantine_keys.add(k)
                            except Exception:
                                continue
                except OSError:
                    pass
            if key in self._quarantine_keys:
                self.quarantine_lines += 1  # 本次打开遇到的坏行仍计数，只是不重复落档
                return
            rec = {
                "at": utc_now_iso(), "source": source, "reason": reason, "key": key,
                "raw_b64": base64.b64encode(raw_line[:65536]).decode("ascii"),
                "truncated": len(raw_line) > 65536,
            }
            with open(qpath, "ab") as fh:
                fh.write(_jsonl_bytes(rec))
                fh.flush()
            self._quarantine_keys.add(key)
            self.quarantine_lines += 1
            self.quarantine_new += 1
        except OSError:
            pass

    def _load_one(self, path: str, is_index: bool) -> None:
        """按字节读：容错非法 UTF-8；把无换行的尾行封口，后续 append 不再被它吞掉。"""
        try:
            with open(path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return
        if raw.startswith(b"\xef\xbb\xbf"):
            raw = raw[3:]
        had_unterminated = bool(raw) and not raw.endswith(b"\n")
        lines = raw.split(b"\n")
        for i, bline in enumerate(lines):
            if i == len(lines) - 1 and bline == b"":
                break
            if not bline.strip():
                continue
            try:
                text = bline.decode("utf-8")
            except UnicodeDecodeError:
                self.malformed_lines += 1
                self.utf8_error_lines += 1
                self._quarantine(os.path.basename(path), bline, "invalid_utf8")
                continue
            text = text.strip()
            if not text:
                continue
            try:
                obj = json.loads(text)
            except json.JSONDecodeError:
                self.malformed_lines += 1
                self._quarantine(os.path.basename(path), bline, "invalid_json")
                continue
            if is_index:
                if not isinstance(obj, dict) or "id" not in obj:
                    self.malformed_lines += 1
                    self._quarantine(os.path.basename(path), bline, "bad_index_shape")
                    continue
                norm = normalize_item(obj)
                if norm is None:
                    self.malformed_lines += 1
                    self._quarantine(os.path.basename(path), bline, "bad_index_shape")
                    continue
                obj, changed = norm
                if changed:
                    self.normalized_lines += 1
                if obj["id"] not in self._items:
                    self._order.append(obj["id"])
                self._items[obj["id"]] = obj
            else:
                if not (isinstance(obj, dict) and "id" in obj and isinstance(obj.get("text"), str)):
                    self.malformed_lines += 1
                    self._quarantine(os.path.basename(path), bline, "bad_body_shape")
                    continue
                self._bodies[obj["id"]] = obj["text"]
        if had_unterminated:
            # 读/打开路径绝不能在无写锁时给尾行 append 换行：若另一进程正分块写（哪怕暂停 >2s，
            # 甚至慢盘/卡顿），都会把活写者的记录截成两条坏行（慢写者场景确定性复现）。
            # 这里只把半行当 malformed/quarantine（不改文件），真正封口留给下一次持
            # write_lock 的 append_item -> _seal_partial_line（当前写者已持锁，不怕截别人）。
            self.deferred_partial_seals += 1
            self._sealed_sizes.pop(path, None)
            return
        try:
            self._sealed_sizes[path] = self._stat_sig(os.stat(path))
        except OSError:
            pass

    @staticmethod
    def _stat_sig(st) -> tuple[int, int, int]:
        """文件身份签名：size + mtime_ns + inode。外部同大小改内容/同大小去换行也会变 mtime/ino。"""
        return (int(st.st_size), int(getattr(st, "st_mtime_ns", 0) or 0),
                int(getattr(st, "st_ino", 0) or 0))

    def _load(self) -> None:
        self._load_one(self.index_path, True)
        self._load_one(self.bodies_path, False)

    def count(self) -> int:
        with self._lock:
            return len(self._items)

    def active_count(self) -> int:
        with self._lock:
            return sum(1 for it in self._items.values() if it.get("status") == "active")

    def pointers(self) -> list[dict[str, Any]]:
        """轻量门牌列表（**不含正文**）；检索阶段只应读它。"""
        with self._lock:
            return [
                {
                    "id": it["id"],
                    "title": it.get("title", ""),
                    "kind": it.get("kind", ""),
                    "tags": list(it.get("tags") or []),
                    "importance": it.get("importance", 0.5),
                    "status": it.get("status", "active"),
                    "home": it.get("home", "default"),
                    "pointer": it.get("pointer"),
                    "created_at": it.get("created_at", ""),
                    "updated_at": it.get("updated_at", ""),
                }
                for it in (self._items[i] for i in self._order)
            ]

    def body(self, item_id: str) -> Optional[str]:
        with self._lock:
            return self._bodies.get(item_id)

    def has_body(self, item_id: str) -> bool:
        """正文是否存在（区分「正文为空串」与「门牌孤儿」）。"""
        with self._lock:
            return item_id in self._bodies

    def item(self, item_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            it = self._items.get(item_id)
            return dict(it) if it else None

    def item_with_text(self, item_id: str) -> Optional[dict[str, Any]]:
        """命中后才调用：返回门牌字段 + 这次从家（home bodies）取出的正文。"""
        with self._lock:
            it = self._items.get(item_id)
            if it is None:
                return None
            out = dict(it)
            out["text"] = self._bodies.get(item_id, "")
            return out

    # ---- 写入（调用方必须已在写锁/单通道闸内） ----
    def _seal_partial_line(self, path: str) -> None:
        """若文件末尾没有换行（崩溃半行），先补一个换行，保证后续 append 不会粘到坏行上。"""
        try:
            st = os.stat(path)
            if st.st_size == 0:
                return
            # 上次本实例 seal 之后文件大小没变 → 我们自己的 append 一定以换行结尾，省掉一次 read-open
            # （Windows 上每次 read-open 撞安全扫描会让 remember 从 ~1ms 退化到 ~15ms）。
            if self._sealed_sizes.get(path) == self._stat_sig(st):
                return
            with open(path, "rb") as fh:
                fh.seek(-1, os.SEEK_END)
                last = fh.read(1)
            if last != b"\n":
                with open(path, "ab") as fh:
                    fh.write(b"\n")
                    fh.flush()
                self.repaired_partial_lines += 1
            self._sealed_sizes[path] = self._stat_sig(os.stat(path))
        except FileNotFoundError:
            return

    def new_item(self, *, text: str, kind: str = "fact", title: Optional[str] = None,
                 tags: Optional[list[str]] = None, home: str = "default",
                 source: Any = None, importance: float = 0.5, confidence: float = 0.8,
                 retention: str = "normal", status: str = "active",
                 supersedes: Optional[list[str]] = None, item_id: Optional[str] = None,
                 who: str = "memory-v2", now: Optional[float] = None) -> tuple[dict[str, Any], str]:
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must be a non-empty string")
        if kind not in VALID_KINDS:
            raise ValueError(f"kind must be one of {VALID_KINDS}")
        if retention not in VALID_RETENTION:
            raise ValueError(f"retention must be one of {VALID_RETENTION}")
        if status not in VALID_STATUS:
            raise ValueError(f"status must be one of {VALID_STATUS}")
        try:
            importance = float(importance)
            confidence = float(confidence)
        except (TypeError, ValueError):
            raise ValueError("importance/confidence must be finite numbers")
        if not math.isfinite(importance) or not math.isfinite(confidence):
            raise ValueError("importance/confidence must be finite numbers")
        tags = _coerce_tags(tags)
        ts = time.time() if now is None else float(now)
        iso = utc_now_iso()
        # fix：入口归一 id/title/supersedes，避免内存 int / 磁盘 str 两套身份、字符串拆成字符列表。
        if item_id is not None and not isinstance(item_id, str):
            item_id = str(item_id)
        # maintenance ：自动 id 从 32bit（hex[:8]）改 64bit（hex[:16]）+ 首次 + 最多 3 次重试（共4次尝试）；
        # 5万条时 32bit 生日碰撞 ≈29%、100k 期望 1.16 次，撞 id 会让整批 batch_write 中止。
        # 调用方显式 item_id 冲突仍按原样 ValueError。
        if item_id:
            iid = item_id
        else:
            day = datetime.fromtimestamp(ts, timezone.utc).strftime('%Y%m%d')
            for _attempt in range(4):
                iid = f"mem-{day}-{uuid.uuid4().hex[:16]}"
                with self._lock:
                    if iid not in self._items:
                        break
        if supersedes is not None:
            if isinstance(supersedes, str):
                supersedes = [supersedes]
            supersedes = [s if isinstance(s, str) else str(s) for s in (supersedes or [])]
            if iid in supersedes:
                raise ValueError(f"item cannot supersede itself: {iid}")
        if title is not None and not isinstance(title, str):
            title = str(title)
        with self._lock:
            if iid in self._items:
                raise ValueError(f"duplicate item id: {iid}")
        if isinstance(source, dict):
            src = dict(source)
            src.setdefault("who", who)
        else:
            src = {"who": str(source) if source else who}
        src.setdefault("quote_hash", _sha256(text))
        item = {
            "id": iid,
            "kind": kind,
            "title": (title.strip() if title else _short_title(text)),
            "home": home,
            "pointer": f"{home}://bodies/{iid}",
            "source": src,
            "importance": float(max(0.0, min(1.0, importance))),
            "confidence": float(max(0.0, min(1.0, confidence))),
            "retention": retention,
            "status": status,
            "supersedes": list(supersedes or []),
            "tags": list(tags or []),
            "created_at": iso,
            "updated_at": iso,
            "revision": 1,
        }
        return item, text

    def append_item(self, item: dict[str, Any], body: str, fsync: bool = True) -> None:
        """先落正文（家），再落门牌；行总是 flush 到 OS（其他 MemoryStore 重开立即可见）。

        fsync=False：不逐条 fsync，只标 dirty；调用方（MemoryEngine.remember）按条数/时间合并 sync()，
        把 2 次 fsync/条的 6ms 固定开销摊薄；batch_write / compact 收尾会强制 sync()。
        调用方负责写锁。
        """
        with self._lock:
            if item["id"] in self._items:
                raise ValueError(f"duplicate item id: {item['id']}")
            self._seal_partial_line(self.bodies_path)
            self._seal_partial_line(self.index_path)
            body_rec = {"id": item["id"], "text": body, "sha256": _sha256(body), "written_at": utc_now_iso()}
            with open(self.bodies_path, "ab") as fh:
                fh.write(_jsonl_bytes(body_rec))
                fh.flush()
                if fsync:
                    os.fsync(fh.fileno())
            self._sealed_sizes[self.bodies_path] = self._stat_sig(os.stat(self.bodies_path))
            with open(self.index_path, "ab") as fh:
                fh.write(_jsonl_bytes(item))
                fh.flush()
                if fsync:
                    os.fsync(fh.fileno())
            self._sealed_sizes[self.index_path] = self._stat_sig(os.stat(self.index_path))
            self._items[item["id"]] = item
            self._order.append(item["id"])
            self._bodies[item["id"]] = body
            if fsync:
                # 若之前还有未 sync 的批写，这次一起落盘
                if self.dirty:
                    self._sync_files_unlocked()
                self.dirty = False
            else:
                self.dirty = True

    def _sync_files_unlocked(self) -> None:
        for p in (self.bodies_path, self.index_path):
            if os.path.exists(p):
                with open(p, "ab") as fh:
                    fh.flush()
                    os.fsync(fh.fileno())

    def sync(self) -> None:
        """把目前为止已 flush 的追加写入 fsync 到盘（幂等；无 dirty 时几乎零开销）。"""
        with self._lock:
            if not self.dirty:
                return
            self._sync_files_unlocked()
            self.dirty = False

    def mark_superseded(self, old_ids: list[str], new_id: str) -> int:
        """写错不撕：旧记录只改 status 并留 updated_at，整份 index 原子重写。"""
        changed = 0
        with self._lock:
            # fix ：必须先在写锁内以磁盘状态合并（含两边都有的 id），再改内存；否则
            # 常驻旧进程做任意一次更正会把另一进程已 superseded 的 X 写回 active。
            self._merge_external_for_rewrite()
            now_iso = utc_now_iso()
            for oid in old_ids:
                it = self._items.get(oid)
                if it and it.get("status") != "superseded":
                    it["status"] = "superseded"
                    it["superseded_by"] = new_id
                    it["updated_at"] = now_iso
                    changed += 1
            if changed:
                self._rewrite_index()
        return changed

    def archive(self, item_ids: list[str]) -> int:
        """压缩/整理：把低价值旧条目标记为 retired（不删正文）。"""
        changed = 0
        with self._lock:
            self._merge_external_for_rewrite()
            now_iso = utc_now_iso()
            for oid in item_ids:
                it = self._items.get(oid)
                if it and it.get("status") == "active":
                    it["status"] = "retired"
                    it["updated_at"] = now_iso
                    changed += 1
            if changed:
                self._rewrite_index()
        return changed

    def _merge_external_for_rewrite(self) -> None:
        """整份重写前，把磁盘上别的进程刚追加、本实例还没见过的 id 合并进来（防覆盖丢门牌）。"""
        for path, is_index in ((self.index_path, True), (self.bodies_path, False)):
            try:
                with open(path, "rb") as fh:
                    raw = fh.read()
            except FileNotFoundError:
                continue
            if raw.startswith(b"\xef\xbb\xbf"):
                raw = raw[3:]
            for bline in raw.split(b"\n"):
                if not bline.strip():
                    continue
                try:
                    obj = json.loads(bline.decode("utf-8"))
                except Exception:
                    continue
                if is_index and isinstance(obj, dict) and obj.get("id"):
                    norm = normalize_item(obj)
                    if norm is None:
                        continue
                    obj, _changed = norm
                    if obj["id"] not in self._items:
                        self._order.append(obj["id"])
                    self._items[obj["id"]] = obj  # 磁盘为准（含已有 id 的最新状态）
                elif (not is_index and isinstance(obj, dict) and obj.get("id")
                      and isinstance(obj.get("text"), str)):
                    self._bodies[obj["id"]] = obj["text"]

    def _rewrite_index(self) -> None:
        tmp = self.index_path + f".tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
        try:
            with open(tmp, "wb") as fh:
                for iid in self._order:
                    fh.write(_jsonl_bytes(self._items[iid]))
                fh.flush()
                os.fsync(fh.fileno())
        except BaseException:
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise
        # fix：跨进程并发（如对方正在 _load 读 index.jsonl）时 os.replace 瞬报
        # PermissionError(WinError 5) → 短重试；重写全程在写锁内，重试窗口足够。
        last_err: Optional[OSError] = None
        for _attempt in range(10):
            try:
                os.replace(tmp, self.index_path)
                try:
                    self._sealed_sizes[self.index_path] = self._stat_sig(os.stat(self.index_path))
                except OSError:
                    pass
                return
            except PermissionError as exc:
                last_err = exc
                time.sleep(0.005)
        raise last_err  # type: ignore[misc]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            size = lambda p: os.path.getsize(p) if os.path.exists(p) else 0
            missing_body = sum(1 for iid in self._items if iid not in self._bodies)
            orphan_bodies = sum(1 for iid in self._bodies if iid not in self._items)
            return {
                "path": self.state_dir,
                "items": len(self._items),
                "active": sum(1 for it in self._items.values() if it.get("status") == "active"),
                "bodies": len(self._bodies),
                "items_missing_body": missing_body,
                "orphan_bodies": orphan_bodies,
                "malformed_lines": self.malformed_lines,
                "quarantine_lines": self.quarantine_lines,
                "repaired_partial_lines": self.repaired_partial_lines,
                "utf8_error_lines": self.utf8_error_lines,
                "normalized_lines": self.normalized_lines,
                "deferred_partial_seals": self.deferred_partial_seals,
                "quarantine_new": self.quarantine_new,
                "schema": SCHEMA_VERSION,
                "index_bytes": size(self.index_path),
                "bodies_bytes": size(self.bodies_path),
            }
