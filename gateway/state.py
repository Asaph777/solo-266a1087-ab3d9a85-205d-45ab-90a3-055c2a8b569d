"""灰度分流状态机。

规则（与需求逐条对应）：
1. 每轮试跑最多把 TRIAL_QUOTA(=20) 笔查询交给新版，超额的直接走旧版，无需等待试跑结束。
2. 新版答复成功 -> 用新版答复；新版报错或超时 -> 回落旧版答复，该笔仍计一次失败。
3. 累计 FAILURE_LIMIT(=2) 次失败 -> 立即停止分流（回落全量旧版，未完成的在途请求不影响新轮）。
4. 收齐 20 笔试跑结果且失败不足 2 次 -> 全量切换到新版。
5. 停止后可马上重开；旧轮迟到的结果不计入新轮（round_id 校验）。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Deque, Optional

TRIAL_QUOTA = 20
FAILURE_LIMIT = 2
LOG_LIMIT = 200


class Mode(str, Enum):
    IDLE = "idle"                      # 未开始试跑：全部走旧版
    TRIAL_RUNNING = "trial_running"    # 试跑中：按 20 笔配额分流
    SWITCHED = "switched"              # 试跑达标：全量新版
    STOPPED = "stopped"                # 失败达标/手动停止：全部走旧版，可重开


@dataclass
class Round:
    round_id: int
    mode: Mode
    dispatched: int = 0          # 已派给新版的笔数（含在途），上限 20
    collected: int = 0           # 已收回结果的笔数（成功+失败）
    failures: int = 0            # 新版报错/超时累计
    successes: int = 0
    started_at: float = field(default_factory=time.time)
    ended_at: Optional[float] = None
    end_reason: Optional[str] = None


@dataclass
class QueryRecord:
    seq: int
    tracking_no: str
    round_id: Optional[int]
    target: str                  # 实际首选版本 v1/v2
    answered_by: str             # 最终答复版本 v1/v2
    fallback: bool               # 是否发生 v2->v1 回落
    outcome: str                 # success / fallback / old_direct
    http_status: int
    elapsed_ms: int
    detail: str
    at: float = field(default_factory=time.time)


class GrayState:
    """进程内灰度状态；uvicorn 单 worker 下有效。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._counter = itertools.count(1)
        self.round: Optional[Round] = None
        self.records: Deque[QueryRecord] = deque(maxlen=LOG_LIMIT)
        self.events: Deque[dict] = deque(maxlen=LOG_LIMIT)
        self._record_seq = itertools.count(1)

    # ---------- 内部工具 ----------
    def _log_event(self, kind: str, message: str) -> None:
        self.events.appendleft(
            {"at": time.time(), "kind": kind, "message": message}
        )

    def snapshot(self) -> dict[str, Any]:
        r = self.round
        return {
            "mode": r.mode.value if r else Mode.IDLE.value,
            "round": None
            if r is None
            else {
                "round_id": r.round_id,
                "mode": r.mode.value,
                "dispatched": r.dispatched,
                "collected": r.collected,
                "successes": r.successes,
                "failures": r.failures,
                "quota": TRIAL_QUOTA,
                "failure_limit": FAILURE_LIMIT,
                "started_at": r.started_at,
                "ended_at": r.ended_at,
                "end_reason": r.end_reason,
            },
            "recent_queries": [vars(q) for q in list(self.records)[:50]],
            "events": list(self.events)[:30],
        }

    # ---------- 值班员操作 ----------
    async def start_trial(self) -> Round:
        """开启新一轮试跑。停止后可立即重开，旧轮即刻作废。"""
        async with self._lock:
            rid = next(self._counter)
            self.round = Round(round_id=rid, mode=Mode.TRIAL_RUNNING)
            self._log_event("start", f"第 {rid} 轮试跑开始，配额 {TRIAL_QUOTA} 笔")
            return self.round

    async def stop_trial(self, reason: str = "manual_stop") -> Optional[Round]:
        """手动停止当前轮（SWITCHED 状态下即撤回新版，回到全量旧版）。"""
        async with self._lock:
            r = self.round
            if r is None or r.mode not in (Mode.TRIAL_RUNNING, Mode.SWITCHED):
                return r
            r.mode = Mode.STOPPED
            r.ended_at = time.time()
            r.end_reason = reason
            self._log_event("stop", f"第 {r.round_id} 轮已停止：{reason}")
            return r

    # ---------- 查询路由 ----------
    async def reserve(self) -> tuple[Optional[int], str]:
        """决定一笔查询的首选版本，并在锁内原子占用配额。

        返回 (round_id, target)。target 为 "v2" 时占用一个新版名额；
        非试跑中/已超额/已停止时 target 为 "v1"，round_id 可能为 None。
        """
        async with self._lock:
            r = self.round
            if r is None or r.mode != Mode.TRIAL_RUNNING:
                if r is not None and r.mode == Mode.SWITCHED:
                    # 全量切换后所有查询都走新版，但不占试跑配额
                    return r.round_id, "v2"
                return (r.round_id if r else None), "v1"

            if r.dispatched >= TRIAL_QUOTA:
                # 超额直接走旧版，不必等试跑结束
                return r.round_id, "v1"

            r.dispatched += 1
            return r.round_id, "v2"

    async def record_outcome(
        self,
        round_id: Optional[int],
        tracking_no: str,
        target: str,
        answered_by: str,
        fallback: bool,
        http_status: int,
        elapsed_ms: int,
        detail: str,
    ) -> None:
        """登记一笔查询结果；同时推进状态机。"""
        async with self._lock:
            r = self.round
            current_id = r.round_id if r else None
            stale = (round_id is not None and r is None) or (
                r is not None and round_id != r.round_id
            )

            outcome = (
                "old_direct"
                if target == "v1" and answered_by == "v1" and not fallback
                else ("fallback" if fallback else "success")
            )
            rec = QueryRecord(
                seq=next(self._record_seq),
                tracking_no=tracking_no,
                round_id=round_id,
                target=target,
                answered_by=answered_by,
                fallback=fallback,
                outcome=outcome,
                http_status=http_status,
                elapsed_ms=elapsed_ms,
                detail=("stale_round_ignored " if stale else "") + detail,
            )
            self.records.appendleft(rec)

            # 旧轮迟到结果：只留日志，不计入新轮
            if stale:
                self._log_event(
                    "stale",
                    f"第 {round_id} 轮迟到结果（{tracking_no}，{answered_by}）已忽略，"
                    f"当前为第 {current_id} 轮",
                )
                return

            # 只有试跑中、且这笔确实派给了新版，才参与试跑计数
            if r is None or r.mode != Mode.TRIAL_RUNNING or target != "v2":
                return

            r.collected += 1
            if fallback:
                r.failures += 1
                self._log_event(
                    "failure",
                    f"第 {r.round_id} 轮失败 +1（{r.failures}/{FAILURE_LIMIT}）："
                    f"{tracking_no} {detail}",
                )
            else:
                r.successes += 1

            # 规则 3：累计 2 次失败立即停止分流
            if r.failures >= FAILURE_LIMIT:
                r.mode = Mode.STOPPED
                r.ended_at = time.time()
                r.end_reason = "failure_limit_reached"
                self._log_event(
                    "auto_stop",
                    f"第 {r.round_id} 轮累计 {r.failures} 次失败，立即停止分流，回退全量旧版",
                )
                return

            # 规则 4：收齐 20 笔且失败不足 2 次 -> 全量切换
            if r.collected >= TRIAL_QUOTA and r.failures < FAILURE_LIMIT:
                r.mode = Mode.SWITCHED
                r.ended_at = time.time()
                r.end_reason = "trial_passed"
                self._log_event(
                    "switch",
                    f"第 {r.round_id} 轮收齐 {TRIAL_QUOTA} 笔结果"
                    f"（成功 {r.successes}，失败 {r.failures}），全量切换新版",
                )


state = GrayState()
