#!/usr/bin/env python3
"""Synthetic local demo for the memory_v2 engine (no personal data).

Creates a temporary state directory under the system temp dir, runs the
cold-start gate, stores and recalls one synthetic note, then removes the
temporary directory.
"""
from __future__ import annotations

import pathlib
import shutil
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from memory_v2 import MemoryEngine  # noqa: E402


def main() -> int:
    state = tempfile.mkdtemp(prefix="dsh-memory-v2-demo-")
    try:
        engine = MemoryEngine(state, test_mode=True)
        before = engine.recall("synthetic oat milk")
        assert before.degraded and before.reason == "cold_start_unconfirmed"

        # The fixed confirmation token is a protocol gate, not authentication.
        engine.confirm_start(by="主人")
        engine.recover_plugins()
        engine.remember(
            "Synthetic demo note: warm oat milk, no sugar.",
            kind="preference",
            title="Synthetic oat milk note",
            tags=["synthetic", "demo"],
            item_id="demo-oat-milk",
        )
        result = engine.recall("oat milk", top_k=3)
        assert any(hit.id == "demo-oat-milk" for hit in result.hits), result
        print(f"demo ok: hits={len(result.hits)} degraded={result.degraded} reason={result.reason}")
        print("synthetic demo state removed:", state)
        return 0
    finally:
        shutil.rmtree(state, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
