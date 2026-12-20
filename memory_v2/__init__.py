"""memory_v2 · 新记忆系统初版（防冲撞护栏 + 统一读写路径）。

入口：``MemoryEngine``（别名 ``MemoryHub``）。
运行测试：``python -m unittest discover -s tests -v``（cwd = project root）
运行体验：``python -m memory_v2.cli demo``
"""
from .engine import MemoryEngine, MemoryHub, VERSION
from .guards import (
    CircuitBreaker, Deadline, DeadlineExceeded, FileLock, GateBusy, HeavyGate,
    LockTimeout, Watchdog,
)
from .coldstart import ColdStartGate, ColdStartUnconfirmed, SessionSlimGate, shrink_for_reinjection
from .store import MemoryStore
from .types import RecallBudget, RecallHit, RecallResult, estimate_tokens

__all__ = [
    "MemoryEngine", "MemoryHub", "VERSION", "MemoryStore", "RecallBudget", "RecallHit",
    "RecallResult", "estimate_tokens", "FileLock", "HeavyGate", "GateBusy", "LockTimeout",
    "CircuitBreaker", "Deadline", "DeadlineExceeded", "Watchdog", "ColdStartGate",
    "ColdStartUnconfirmed", "SessionSlimGate", "shrink_for_reinjection",
]
