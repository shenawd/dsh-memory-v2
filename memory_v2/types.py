"""memory_v2 公共数据类型（无第三方依赖，Python 3.10+）。

设计要点（对应 P0）：
- RecallBudget 把「候选数 / token / 耗时 / top-k」全部显式化，默认都是硬上限。
- RecallResult 永远返回一个可序列化对象：命中（可能为空/截断）+ degraded 标志 + reason + spent。
- estimate_tokens 是本系统内部统一的确定性估算口径（不是任何模型的真实 tokenizer）：
  CJK 字符 1 token / 个；ASCII 字母数字 4 字符 ≈ 1 token；空白不计，其他符号 0.5 token / 个。
"""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any, Optional


def _is_cjk(ch: str) -> bool:
    o = ord(ch)
    return (
        0x4E00 <= o <= 0x9FFF
        or 0x3400 <= o <= 0x4DBF
        or 0xF900 <= o <= 0xFAFF
        or 0x3040 <= o <= 0x30FF  # 假名（混排文本里也按字算）
        or 0xAC00 <= o <= 0xD7AF  # 谚文
    )


def estimate_tokens(text: str, deadline: Any = None) -> int:
    """确定性 token 估算；只用于预算闸，不承诺与某个模型 tokenizer 一致。"""
    if not text:
        return 0
    cjk = 0
    ascii_alnum = 0
    other = 0.0
    for i, ch in enumerate(text):
        if deadline is not None and (i & 32767) == 0:
            deadline.check("estimate_tokens")
        if ch.isspace():
            continue
        if _is_cjk(ch):
            cjk += 1
        elif ch.isascii() and ch.isalnum():
            ascii_alnum += 1
        else:
            other += 0.5
    return max(1, cjk + (ascii_alnum + 3) // 4 + int(other + 0.999))


@dataclass
class RecallBudget:
    """一次 recall 的硬预算。任何一项越线都只能降级，不允许「再多找一点」。"""

    max_candidates: int = 200      # 最多评分的候选记忆条数（架构契约默认 200，上限 512）
    max_tokens: int = 1500         # 返回 hits 的估算 token 总上限（只算正文，不算外壳）
    time_budget_ms: float = 500.0  # 合作式截止时间；到点立即停并返回降级结果（契约默认 500ms）
    top_k: int = 3                 # 最多返回几条（契约默认 3，上限 5）
    wait_ms: float = 0.0           # 单通道闸拿不到时允许等多久（默认不排队，立即降级）

    def __post_init__(self) -> None:
        if self.max_candidates < 1:
            raise ValueError("max_candidates must be >= 1")
        if self.max_tokens < 1:
            raise ValueError("max_tokens must be >= 1")
        if self.time_budget_ms <= 0:
            raise ValueError("time_budget_ms must be > 0")
        if self.top_k < 1:
            raise ValueError("top_k must be >= 1")
        if self.wait_ms < 0:
            raise ValueError("wait_ms must be >= 0")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RecallHit:
    id: str
    text: str
    score: float
    ts: str
    kind: str
    tags: list[str] = field(default_factory=list)
    tokens: int = 0
    truncated: bool = False
    # fix 新增（全部向后兼容、默认不改变排序/命中）：
    missing_body: bool = False        # 门牌存在但正文缺失（孤儿门牌）：上层应视为数据不完整
    title_overlap: int = 0            # 与 title+kind+tags 共享的查询 token 数（打分分解）
    body_only_idf2: float = 0.0       # 仅正文命中的 IDF² 贡献（打分分解）

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RecallResult:
    hits: list[RecallHit] = field(default_factory=list)
    degraded: bool = False
    reason: Optional[str] = None
    spent: dict[str, Any] = field(default_factory=dict)
    # fix 新增：置信度提示（启发式，非语义判定）。
    # "high" = top1 覆盖足够多区分性查询 token；"low" = 覆盖不足/无标题重叠 → abstain_suggested=True。
    # 只读提示，不改变 hits/score/degraded；真正的语义 abstain 仍需 embedding/上层判定。
    confidence_hint: Optional[str] = None
    abstain_suggested: bool = False
    # 轻量说明：告诉调用方「这次给的是降级结果还是正常结果」，以及下一跳可以做什么。
    # 注意：degraded=True 时也可能有部分 hits（例如 token 预算只够放前 1 条）。

    def to_dict(self) -> dict[str, Any]:
        return {
            "hits": [h.to_dict() for h in self.hits],
            "degraded": self.degraded,
            "reason": self.reason,
            "spent": self.spent,
            "confidence_hint": self.confidence_hint,
            "abstain_suggested": self.abstain_suggested,
        }

    @property
    def total_tokens(self) -> int:
        return sum(h.tokens for h in self.hits)


# 降级原因常量（避免各处手写不一致）
REASON_DUPLICATE_TURN = "duplicate_turn"
REASON_COLD_START = "cold_start_unconfirmed"
REASON_PLUGIN_DEFERRED = "plugin_deferred"
REASON_BUSY = "busy"
REASON_CIRCUIT_OPEN = "circuit_open"
REASON_TIMEOUT = "timeout"
REASON_BUDGET_TOKENS = "budget_tokens"
REASON_BUDGET_CANDIDATES = "budget_candidates"
REASON_NO_MATCH = "no_match"
REASON_EMPTY_QUERY = "empty_query"
