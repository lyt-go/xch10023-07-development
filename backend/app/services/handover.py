"""节点交接领域服务：登记交出/接手节点，并在生效时刻转移在途投递的办理资格。"""
from __future__ import annotations

import time
from typing import Any

from app.services.base import BaseModuleService
from app.store import store
from app.timeutil import moment_text, parse_moment


class HandoverService(BaseModuleService):
    MODULE = "handover"
    ENTITY = "节点交接"
    OPERATION_TERM = "完成交接"
    ACTION_HOLD = None
    LIST_FIELDS = ["交出节点", "接手节点", "生效时刻", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["交出节点", "接手节点", "生效时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"完成交接": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # Actions that make the handover effective for the queue.
    APPLY_ACTIONS = {"完成交接"}
    REVOKE_ACTIONS = {"撤回记录"}

    # ------------------------------------------------------------------
    # Eligibility

    def eligibility(self, entry: dict[str, Any], *, now: float | None = None) -> dict[str, Any]:
        now = now if now is not None else time.time()
        effective_at = parse_moment(entry.get("生效时刻"), now=now)
        confirmed_at = parse_moment(entry.get("确认时刻"), now=now)
        status = entry.get("status")

        if status == "已撤回":
            state = "已撤回"
        elif status != "已确认":
            state = "未确认"
        elif effective_at is None:
            state = "时刻无法识别"
        elif effective_at <= now:
            state = "已生效"
        else:
            state = "待生效"

        return {
            "handover_id": entry.get("id"),
            "交出节点": entry.get("交出节点"),
            "接手节点": entry.get("接手节点"),
            "生效时刻": entry.get("生效时刻"),
            "确认时刻": entry.get("确认时刻"),
            "接手资格生效时刻": moment_text(effective_at) or entry.get("生效时刻"),
            "资格生效时刻": moment_text(effective_at) or entry.get("生效时刻"),
            "eligible_at": effective_at,
            "confirmed_at": confirmed_at,
            "接手资格状态": state,
            "eligible": state == "已生效",
            "有效": state == "已生效",
            "responsible": (
                entry.get("接手节点")
                if state == "已生效"
                else entry.get("交出节点")
                if state in ("待生效", "未确认")
                else None
            ),
        }

    # ------------------------------------------------------------------
    # Base hooks

    def _run_action(self, entry_id: int, action: str):
        entry, message = super()._run_action(entry_id, action)
        if entry is None:
            return entry, message

        if action in self.APPLY_ACTIONS:
            entry["确认时刻"] = moment_text(time.time())
            entry["eligible_at"] = parse_moment(entry.get("生效时刻")) or time.time()
            linked = self._apply(entry)
            entry["覆盖投递"] = linked["覆盖投递"]
            # Never persist lease credentials in the business record; the queue
            # detail endpoint is the only place a live token is shown.
            entry["重送投递"] = [
                {key: value for key, value in row.items() if key != "token"}
                for row in linked["重送投递"]
            ]
            entry["已办结跳过"] = linked["已办结跳过"]
            entry["接手资格生效时刻"] = moment_text(linked["eligible_at"])
            entry["接手资格状态"] = (
                "已生效" if linked["eligible_at"] <= time.time() else "待生效"
            )
            message = (
                f"{self.ENTITY}已{action}，{len(linked['覆盖投递'])} 条在途投递"
                f"纳入交接，{len(linked['重送投递'])} 条已转给接手节点"
            )
        elif action in self.REVOKE_ACTIONS:
            released = self._revoke(entry)
            entry["退回投递"] = released["released"]
            entry["接手资格状态"] = "已撤回"
            message = f"{self.ENTITY}已{action}，{len(released['released'])} 条在途投递已退回原节点"

        entry["eligibility"] = self.eligibility(entry)
        return entry, message

    # ------------------------------------------------------------------
    # Queue integration (imported lazily to avoid a module cycle)

    @staticmethod
    def _queue():
        from app.dispatch_feature import apply_handover, handover_snapshot, revoke_handover

        return apply_handover, handover_snapshot, revoke_handover

    def _apply(self, entry: dict[str, Any]) -> dict[str, Any]:
        apply_handover, _, _ = self._queue()
        return apply_handover(entry)

    def _revoke(self, entry: dict[str, Any]) -> dict[str, Any]:
        _, _, revoke_handover = self._queue()
        return revoke_handover(entry)

    # ------------------------------------------------------------------
    # Reads

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        entry = super().get_entry(entry_id)
        if entry is not None:
            entry = dict(entry)
            entry["eligibility"] = self.eligibility(entry)
            _, handover_snapshot, _ = self._queue()
            try:
                entry["dispatch"] = handover_snapshot(entry)
            except Exception:  # pragma: no cover - queue unavailable is not fatal
                entry["dispatch"] = None
        return entry

    def list_entries(self, **kwargs):
        rows, total = super().list_entries(**kwargs)
        enriched = []
        for row in rows:
            item = dict(row)
            item["eligibility"] = self.eligibility(item)
            enriched.append(item)
        return enriched, total

    def domain_snapshot(self) -> dict[str, Any]:
        snapshot = super().domain_snapshot()
        rows = store.rows(self.MODULE)
        now = time.time()
        snapshot["eligible"] = sum(
            1 for row in rows if self.eligibility(row, now=now)["接手资格状态"] == "已生效"
        )
        snapshot["pending_switch"] = sum(
            1 for row in rows if self.eligibility(row, now=now)["接手资格状态"] == "待生效"
        )
        return snapshot
