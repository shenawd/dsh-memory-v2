# -*- coding: utf-8 -*-
"""dsh-memory-v2 plugin worker — persistent JSON-lines bridge to memory_v2.

One worker process == one MemoryEngine boot (ColdStartGate starts unconfirmed).
Protocol:
  stdin:  {"id": <any>, "method": "<name>", "params": {...}}
  stdout: {"id": <any>, "ok": true, "result": ...}
          {"id": <any>, "ok": false, "error": {"type": "...", "message": "..."}}

Only stdio protocol output goes to stdout; diagnostics/import errors go to stderr.
Never auto-confirms, never auto-recovers plugins, never reads/writes other memory stores.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from memory_v2 import MemoryEngine, RecallBudget, shrink_for_reinjection  # noqa: E402


def _safe_json(obj):
    # engine returns plain dict/list/str/numbers; dataclasses converted before here.
    return json.loads(json.dumps(obj, ensure_ascii=False, default=str))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--test-mode", action="store_true")
    ap.add_argument("--gate-wait-ms", type=float, default=None)
    args = ap.parse_args()

    try:
        kwargs = {"test_mode": args.test_mode}
        if args.gate_wait_ms is not None:
            kwargs["gate_wait_ms"] = float(args.gate_wait_ms)
        eng = MemoryEngine(args.state_dir, **kwargs)
    except Exception:
        traceback.print_exc(file=sys.stderr)
        return 2

    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    sys.stdin.reconfigure(encoding="utf-8")

    def handle(method: str, p: dict):
        if method == "health":
            return eng.health()
        if method == "confirm_start":
            return eng.confirm_start(by=p.get("by", "主人"))
        if method == "recover_next_plugin":
            return {"recovered": eng.recover_next_plugin()}
        if method == "recover_plugins":
            return {"recovered": eng.recover_plugins()}
        if method == "remember":
            if not isinstance(p.get("text"), str):
                raise ValueError("text (string) is required")
            kw = dict(text=p["text"])
            for k in ("kind", "title", "tags", "home", "source", "importance", "confidence",
                      "retention", "supersedes", "item_id", "who"):
                if k in p and p[k] is not None:
                    kw[k] = p[k]
            if p.get("write_wait_ms") is not None:
                kw["write_wait_ms"] = float(p["write_wait_ms"])
            item = eng.remember(**kw)
            return {"item": item}
        if method == "recall":
            q = p.get("query")
            if not isinstance(q, str) or not q.strip():
                raise ValueError("query (non-empty string) is required")
            budget = None
            b = p.get("budget")
            if isinstance(b, dict):
                allowed = {k: b[k] for k in ("max_candidates", "max_tokens", "time_budget_ms", "top_k", "wait_ms")
                           if k in b and b[k] is not None}
                budget = RecallBudget(**allowed)
            top_k = p.get("top_k")
            if top_k is not None:
                top_k = int(top_k)
            res = eng.recall(q, top_k=top_k, budget=budget,
                             turn_id=p.get("turn_id"), session_id=p.get("session_id", "default"),
                             request_id=p.get("request_id"))
            out = res.to_dict()
            for h in out.get("hits", []):
                it = eng.store.item(h.get("id")) or {}
                h["title"] = it.get("title")
            out["total_tokens"] = int(getattr(res, "total_tokens", sum(int(h.get("tokens", 0)) for h in out.get("hits", []))))
            out["top_k"] = int(top_k) if top_k is not None else int((budget or RecallBudget()).top_k)
            return out
        if method == "observe_session":
            return eng.observe_session(str(p["session_id"]), int(p["context_tokens"]), int(p.get("log_bytes", 0) or 0))
        if method == "compact":
            return eng.compact(time_budget_ms=float(p.get("time_budget_ms", 1500.0)))
        if method == "shrink_for_reinjection":
            msgs = p.get("messages")
            if not isinstance(msgs, list):
                raise ValueError("messages (list of objects) is required")
            kw = {}
            for k in ("keep_last", "keep_recent_tool_chars", "old_tool_placeholder_chars"):
                if p.get(k) is not None:
                    kw[k] = int(p[k])
            out = shrink_for_reinjection(msgs, **kw)
            return {"count": len(out), "messages": out}
        raise ValueError("unknown method: " + str(method))

    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        rid = None
        try:
            req = json.loads(line)
            rid = req.get("id")
            method = str(req.get("method") or "")
            params = req.get("params") or {}
            if not isinstance(params, dict):
                raise ValueError("params must be an object")
            if method == "shutdown":
                # fix  修复：干净退出前收口——
                # ① store.sync()：remember 是 fsync=False 合并提交（每 32 条才 fsync），
                #    不收口则掉电窗口可达「最多 31 条 × 任意闲置时长」（文档宣称 ≤0.25s 但无计时器）。
                # ② sessions.flush()：observe 合批 5s 窗口内的计数观察随退出丢失。
                # 两者都不影响已立即落盘的决策类状态（归档/更正），只是补上计数与 fsync 保证。
                # ：优雅退出必须落到盘；最终 flush 失败要明确报错（ok:false），不能静默 bye。
                errors: list[str] = []
                try:
                    eng.store.sync()
                except Exception as exc:  # noqa: BLE001
                    errors.append("store.sync: " + repr(exc))
                try:
                    eng.sessions.flush()
                except Exception as exc:  # noqa: BLE001
                    errors.append("sessions.flush: " + repr(exc))
                if errors:
                    raise RuntimeError("worker shutdown flush failed: " + "; ".join(errors))
                sys.stdout.write(json.dumps({"id": rid, "ok": True, "result": {"bye": True}}, ensure_ascii=False) + "\n")
                sys.stdout.flush()
                break
            result = handle(method, params)
            out = {"id": rid, "ok": True, "result": _safe_json(result)}
        except Exception as e:  # report to caller; do not die
            out = {"id": rid, "ok": False, "error": {"type": type(e).__name__, "message": str(e)[:2000]}}
            if os.environ.get("MEMORY_V2_WORKER_DEBUG"):
                traceback.print_exc(file=sys.stderr)
        sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
