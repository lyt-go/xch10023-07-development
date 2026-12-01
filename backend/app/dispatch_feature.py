"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

Besides ordinary leases, the queue understands *in-flight node handovers*: when a
confirmed handover takes effect, unfinished deliveries held by the handing-over
node are re-issued to the successor only.  The original lease token is retired at
the effective instant, and every delivery can be completed exactly once, keeping
the node that actually completed it as the responsible party.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, model_validator

from app.store import store
from app.timeutil import moment_text, parse_moment

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60

# Columns added after the first release.  Existing databases are migrated in
# place so a running service keeps its assignments.
_EXTRA_COLUMNS = {
    "created_at": "REAL",
    "claimed_at": "REAL",
    "completed_by": "TEXT",
    "completed_at": "REAL",
    "result": "TEXT",
    "handover_id": "INTEGER",
    "original_worker": "TEXT",
    "original_token": "TEXT",
    "successor": "TEXT",
    "eligible_at": "REAL",
    "target_worker": "TEXT",
    "reissued_at": "REAL",
    "reissue_count": "INTEGER NOT NULL DEFAULT 0",
}


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    """A completion receipt.

    ``token`` is the normal lease credential.  During an effective handover the
    successor may confirm with ``worker`` alone; the handover record is what
    proves its eligibility.  Supplying both is allowed and they must agree.
    """

    token: str | None = Field(default=None, min_length=1, max_length=100)
    worker: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")
    result: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def _credential_present(self):
        if not self.token and not self.worker:
            raise ValueError("需要租约凭据或执行节点")
        return self


class Takeover(BaseModel):
    worker: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")
    node: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")

    @property
    def actor(self) -> str | None:
        return (self.worker or self.node or "").strip() or None


class HandoverRequest(BaseModel):
    """Create or approve an in-flight handover.

    Either reference an existing handover record with ``handover_id`` (and
    approve / revoke it), or register the three business fields directly.
    """

    handover_id: int | None = Field(default=None, alias="handover_id")
    original: str | None = Field(default=None, alias="交出节点", max_length=100)
    successor: str | None = Field(default=None, alias="接手节点", max_length=100)
    effective_at: str | None = Field(default=None, alias="生效时刻", max_length=100)
    reference: str | None = Field(default=None, alias="登记编号", max_length=100)
    owner: str | None = Field(default=None, alias="负责人", max_length=100)
    version: str | None = Field(default=None, alias="生效版本", max_length=100)
    note: str | None = Field(default=None, alias="附注", max_length=2000)
    approve: bool = True

    model_config = {"populate_by_name": True}


def _node_eq(left: Any, right: Any) -> bool:
    return str(left or "").strip().casefold() == str(right or "").strip().casefold()


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            _migrate(conn)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS handover_receipts ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "handover_id INTEGER NOT NULL, job_id INTEGER NOT NULL, "
                "node TEXT, role TEXT, accepted INTEGER NOT NULL, "
                "detail TEXT, created_at REAL NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _migrate(conn: sqlite3.Connection) -> None:
    existing = {row[1] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for name, declaration in _EXTRA_COLUMNS.items():
        if name not in existing:
            conn.execute(f"ALTER TABLE deliveries ADD COLUMN {name} {declaration}")


def _value(row: sqlite3.Row, key: str, default=None):
    try:
        return row[key]
    except (IndexError, KeyError):
        return default


def public(row, *, detail: bool = False):
    done = bool(row["done"])
    expires = _value(row, "expires")
    eligible_at = _value(row, "eligible_at")
    successor = _value(row, "successor")
    target_worker = _value(row, "target_worker")
    worker = row["worker"]
    now = time.time()

    if done:
        state = "已完成"
    elif (
        target_worker
        and eligible_at is not None
        and eligible_at <= now
        and not _node_eq(worker, target_worker)
    ):
        state = "待接手"
    elif worker and (expires or 0) > now:
        state = "执行中"
    else:
        state = "待领取"

    payload = dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=worker,
    )
    if detail:
        payload.update(
            expires=expires,
            completed=done,
            completed_by=_value(row, "completed_by"),
            completed_at=_value(row, "completed_at"),
            完成时刻=moment_text(_value(row, "completed_at")),
            责任承担者=_value(row, "completed_by") if done else None,
            result=_value(row, "result"),
            completion=(
                {
                    "by": _value(row, "completed_by"),
                    "at": _value(row, "completed_at"),
                    "at_text": moment_text(_value(row, "completed_at")),
                    "result": _value(row, "result"),
                }
                if done
                else None
            ),
            completion_count=1 if done else 0,
            handover_id=_value(row, "handover_id"),
            original_worker=_value(row, "original_worker"),
            原执行节点=_value(row, "original_worker"),
            successor=successor,
            接手节点=successor,
            target_worker=target_worker,
            eligible_at=eligible_at,
            接手资格生效时刻=moment_text(eligible_at),
            reissue_count=_value(row, "reissue_count") or 0,
        )
    return payload


# ---------------------------------------------------------------------------
# Handover lookup


def _handover_rows() -> list[dict[str, Any]]:
    try:
        return list(store.rows("handover"))
    except Exception:  # pragma: no cover - the store is always available in app
        return []


def _confirmed_handover(handover_id: int | None) -> dict[str, Any] | None:
    if handover_id is None:
        return None
    for row in _handover_rows():
        if row.get("id") == handover_id and row.get("status") == "已确认":
            return row
    return None


def _handover_effective_at(handover: dict[str, Any], *, now: float | None = None) -> float | None:
    return parse_moment(handover.get("生效时刻"), now=now)


def _context_from_handover(handover: dict[str, Any], *, now: float) -> dict[str, Any]:
    eligible_at = parse_moment(handover.get("生效时刻"), now=now)
    return {
        "handover_id": handover.get("id"),
        "original": handover.get("交出节点"),
        "successor": handover.get("接手节点"),
        "eligible_at": eligible_at,
        "effective": eligible_at is not None and eligible_at <= now,
        "record": handover,
    }


def _handover_context(row: sqlite3.Row, *, now: float | None = None) -> dict[str, Any] | None:
    """Return the confirmed handover governing a delivery, if any.

    The linked handover is authoritative.  An unlinked delivery is covered only
    if it is work the handing-over node already held when the switch became
    effective: a scheduled handover governs everything it holds until then, and
    an effective one governs rows created before its switch instant.  New work
    claimed after the switch is not swallowed by a past handover.
    """
    if row["done"]:
        return None
    now = now if now is not None else time.time()
    handover = _confirmed_handover(_value(row, "handover_id"))
    if handover is not None:
        return _context_from_handover(handover, now=now)

    owner = _value(row, "original_worker") or row["worker"]
    if owner is None:
        return None
    # A delivery the owner picked up at or after the switch instant is new work,
    # not part of the handover's in-flight set.
    claimed_at = _value(row, "claimed_at") or _value(row, "created_at")
    for handover in reversed(_handover_rows()):
        if handover.get("status") != "已确认":
            continue
        if not _node_eq(handover.get("交出节点"), owner):
            continue
        eligible_at = _handover_effective_at(handover, now=now)
        if eligible_at is None:
            continue
        if eligible_at <= now and claimed_at is not None and claimed_at >= eligible_at:
            continue
        return _context_from_handover(handover, now=now)
    return None


def _scheduled_handover_for(node: str, *, now: float | None = None) -> dict[str, Any] | None:
    """Confirmed handover of ``node`` whose switch instant has not arrived yet."""
    now = now if now is not None else time.time()
    for handover in reversed(_handover_rows()):
        if handover.get("status") != "已确认":
            continue
        if not _node_eq(handover.get("交出节点"), node):
            continue
        eligible_at = _handover_effective_at(handover, now=now)
        if eligible_at is not None and eligible_at > now:
            return handover
    return None


def _record_handover_receipt(
    conn: sqlite3.Connection,
    *,
    handover_id: int | None,
    job_id: int,
    node: str | None,
    role: str | None,
    accepted: bool,
    detail: str,
) -> None:
    if handover_id is None:
        return
    conn.execute(
        "INSERT INTO handover_receipts(handover_id,job_id,node,role,accepted,detail,created_at) "
        "VALUES (?,?,?,?,?,?,?)",
        (handover_id, job_id, node, role, 1 if accepted else 0, detail, time.time()),
    )


def _receipts_for(conn: sqlite3.Connection, job_id: int) -> list[dict[str, Any]]:
    return [
        {
            "id": row["id"],
            "handover_id": row["handover_id"],
            "job_id": row["job_id"],
            "node": row["node"],
            "role": row["role"],
            "accepted": bool(row["accepted"]),
            "detail": row["detail"],
            "created_at": row["created_at"],
        }
        for row in conn.execute(
            "SELECT * FROM handover_receipts WHERE job_id=? ORDER BY id", (job_id,)
        )
    ]


# ---------------------------------------------------------------------------
# Handover application / withdrawal


def apply_handover(handover: dict[str, Any]) -> dict[str, Any]:
    """Link in-flight deliveries of the handing-over node and re-issue them once.

    The operation is idempotent: repeating the approval does not rotate a token
    that has already been re-issued, and completed deliveries are never touched.
    """
    handover_id = handover.get("id")
    original = handover.get("交出节点")
    successor = handover.get("接手节点")
    now = time.time()
    eligible_at = _handover_effective_at(handover, now=now)
    if eligible_at is None:
        eligible_at = now

    covered: list[dict[str, Any]] = []
    reissued: list[dict[str, Any]] = []
    already_done: list[dict[str, Any]] = []

    with database() as conn:
        rows = conn.execute("SELECT * FROM deliveries ORDER BY id").fetchall()
        for row in rows:
            if row["done"]:
                if _node_eq(row["worker"], original) or _node_eq(
                    _value(row, "original_worker"), original
                ):
                    already_done.append(
                        {
                            "id": row["id"],
                            "reference": row["reference"],
                            "completed_by": _value(row, "completed_by"),
                        }
                    )
                continue
            if not _node_eq(row["worker"], original):
                continue

            same_handover = _value(row, "handover_id") == handover_id
            previous_token = row["token"]
            if same_handover and (row["reissue_count"] or 0) > 0:
                # Already evaluated by this handover.  Keep whatever the
                # successor has since done (claimed or completed); approval is
                # idempotent and never rotates a live token twice.
                conn.execute(
                    "UPDATE deliveries SET handover_id=?, original_worker=?, "
                    "successor=?, eligible_at=?, target_worker=?, "
                    "original_token=COALESCE(original_token, ?) WHERE id=?",
                    (
                        handover_id,
                        original,
                        successor,
                        eligible_at,
                        successor,
                        previous_token,
                        row["id"],
                    ),
                )
                continue

            conn.execute(
                "UPDATE deliveries SET handover_id=?, original_worker=?, successor=?, "
                "eligible_at=?, target_worker=?, original_token=COALESCE(original_token, ?) "
                "WHERE id=?",
                (
                    handover_id,
                    original,
                    successor,
                    eligible_at,
                    successor,
                    previous_token,
                    row["id"],
                ),
            )

            if eligible_at <= now:
                # At/after the switch instant the successor receives the one
                # and only re-issued lease; the outgoing token is retired.
                token = uuid4().hex
                expires = now + LEASE_SECONDS
                reused = False
                conn.execute(
                    "UPDATE deliveries SET worker=?, token=?, expires=?, "
                    "reissued_at=?, reissue_count=COALESCE(reissue_count,0)+1 "
                    "WHERE id=?",
                    (successor, token, expires, now, row["id"]),
                )
            else:
                # Scheduled handover: the original keeps the delivery until the
                # switch instant, when the successor becomes eligible.
                token = None
                expires = None
                reused = False

            covered.append(
                {
                    "id": row["id"],
                    "reference": row["reference"],
                    "state": "待接手" if token is None else "执行中",
                    "worker": successor if token else original,
                    "successor": successor,
                    "eligible_at": eligible_at,
                }
            )
            if token:
                stored = conn.execute(
                    "SELECT * FROM deliveries WHERE id=?", (row["id"],)
                ).fetchone()
                reissued.append(
                    {
                        "id": row["id"],
                        "reference": row["reference"],
                        "worker": stored["worker"],
                        "token": stored["token"],
                        "expires": stored["expires"],
                        "reused": reused,
                    }
                )

    return {
        "handover_id": handover_id,
        "original": original,
        "successor": successor,
        "eligible_at": eligible_at,
        "覆盖投递": covered,
        "重送投递": reissued,
        "已办结跳过": already_done,
    }


def revoke_handover(handover: dict[str, Any]) -> dict[str, Any]:
    """Undo an uncompleted handover, returning deliveries to the original node."""
    handover_id = handover.get("id")
    original = handover.get("交出节点")
    successor = handover.get("接手节点")
    released: list[int] = []
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM deliveries WHERE handover_id=? AND done=0", (handover_id,)
        ).fetchall()
        for row in rows:
            worker = row["worker"]
            if _node_eq(worker, successor) or _node_eq(_value(row, "target_worker"), successor):
                worker = original
            conn.execute(
                "UPDATE deliveries SET worker=?, token=NULL, expires=0, handover_id=NULL, "
                "target_worker=NULL, successor=NULL, eligible_at=NULL WHERE id=?",
                (worker, row["id"]),
            )
            released.append(row["id"])
    return {"handover_id": handover_id, "released": released}


def handover_snapshot(handover: dict[str, Any]) -> dict[str, Any]:
    """Describe eligibility and covered deliveries for API clients.

    Lease credentials are deliberately omitted: the snapshot is also embedded in
    the handover business record and in list views, which are not the place to
    hand out live tokens.
    """
    now = time.time()
    eligible_at = _handover_effective_at(handover, now=now)
    status = handover.get("status")
    if status == "已撤回":
        eligibility = "已撤回"
    elif status != "已确认":
        eligibility = "未确认"
    elif eligible_at is None:
        eligibility = "时刻无法识别"
    elif eligible_at <= now:
        eligibility = "已生效"
    else:
        eligibility = "待生效"

    covered: list[dict[str, Any]] = []
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM deliveries WHERE handover_id=? ORDER BY id", (handover.get("id"),)
        ).fetchall()
        for row in rows:
            item = public(row, detail=True)
            item.pop("expires", None)
            covered.append(item)

    return {
        "接手节点": handover.get("接手节点"),
        "交出节点": handover.get("交出节点"),
        "生效时刻": handover.get("生效时刻"),
        "接手资格生效时刻": moment_text(eligible_at) or handover.get("生效时刻"),
        "资格生效时刻": moment_text(eligible_at) or handover.get("生效时刻"),
        "eligible_at": eligible_at,
        "接手资格状态": eligibility,
        "确认时刻": handover.get("确认时刻"),
        "覆盖投递": covered,
        "重送投递": [
            {
                key: value
                for key, value in row.items()
                if key not in ("expires",)
            }
            for row in covered
            if (row.get("reissue_count") or 0) > 0
        ],
        "在途投递": [row for row in covered if row["state"] != "已完成"],
        "办结投递": [row for row in covered if row["state"] == "已完成"],
    }


# ---------------------------------------------------------------------------
# Queue API


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        now = time.time()
        conn.execute(
            "INSERT INTO deliveries(reference,message,created_at) VALUES (?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, now),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs(
    reference: str | None = None,
    state: str | None = None,
    worker: str | None = None,
    limit: int = 100,
):
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM deliveries ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    result = [public(row, detail=True) for row in rows]
    if reference:
        result = [row for row in result if row["reference"] == reference]
    if state:
        result = [row for row in result if row["state"] == state]
    if worker:
        result = [row for row in result if _node_eq(row.get("worker"), worker)]
    return result


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        receipts = _receipts_for(conn, job_id)
    payload = public(row, detail=True)
    context = _handover_context(row)
    payload["handover"] = (
        {
            "id": context["handover_id"],
            "original": context["original"],
            "successor": context["successor"],
            "eligible_at": context["eligible_at"],
            "接手资格生效时刻": moment_text(context['eligible_at']),
            "effective": context["effective"],
        }
        if context
        else None
    )
    payload["handover_receipts"] = receipts
    return payload


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        rows = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 ORDER BY id"
        ).fetchall()
        chosen = None
        for row in rows:
            target = _value(row, "target_worker")
            eligible_at = _value(row, "eligible_at")
            original = _value(row, "original_worker")
            active = (row["expires"] or 0) > now
            handed_off = target is not None and eligible_at is not None

            if handed_off and eligible_at <= now:
                # At/after the switch instant only the successor is eligible;
                # the outgoing lease no longer confers the right to continue.
                if not _node_eq(item.worker, target):
                    continue
                if active and _node_eq(row["worker"], target) and row["token"]:
                    # The single re-issued lease is handed back, not rotated.
                    return _lease_view(row, now, reused=True)
                chosen = row
                break
            if handed_off and eligible_at > now:
                # Before the switch instant the outgoing node remains eligible,
                # and nobody else may take the delivery early.
                if not _node_eq(item.worker, original or row["worker"]):
                    continue
                if active:
                    continue
                chosen = row
                break
            if active:
                continue
            chosen = row
            break

        if chosen is None:
            raise HTTPException(409, "暂时没有可领取的投递")

        target = _value(chosen, "target_worker")
        token = uuid4().hex
        expires = now + LEASE_SECONDS
        scheduled = None
        if target is not None and _node_eq(item.worker, target):
            # A handover re-send keeps its single issuance counter and retires
            # the outgoing token so a late original receipt is recognisable.
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=?, "
                "original_token=COALESCE(original_token, ?), "
                "reissued_at=?, reissue_count=COALESCE(reissue_count,0)+1 "
                "WHERE id=?",
                (
                    item.worker,
                    token,
                    expires,
                    _value(chosen, "original_token") or chosen["token"],
                    now,
                    chosen["id"],
                ),
            )
        else:
            # A delivery claimed by the handing-over node between approval and
            # the switch instant joins the in-flight set so it transfers too.
            scheduled = _scheduled_handover_for(item.worker, now=now)
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=?, claimed_at=? "
                "WHERE id=?",
                (item.worker, token, expires, now, chosen["id"]),
            )
            if scheduled is not None:
                conn.execute(
                    "UPDATE deliveries SET handover_id=?, original_worker=?, "
                    "successor=?, eligible_at=?, target_worker=? WHERE id=?",
                    (
                        scheduled.get("id"),
                        item.worker,
                        scheduled.get("接手节点"),
                        _handover_effective_at(scheduled, now=now),
                        scheduled.get("接手节点"),
                        chosen["id"],
                    ),
                )
        issued = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (chosen["id"],)
        ).fetchone()
        return _lease_view(issued, now, reused=False)


def _lease_view(row, now: float, *, reused: bool) -> dict[str, Any]:
    return dict(
        id=row["id"],
        token=row["token"],
        expires=row["expires"],
        worker=row["worker"],
        handover_id=_value(row, "handover_id"),
        reused=reused,
        eligible_at=_value(row, "eligible_at"),
    )


@router.post("/jobs/{job_id}/takeover")
@router.post("/jobs/{job_id}/handover")
@router.post("/jobs/{job_id}/take-over")
def takeover(job_id: int, item: Takeover):
    """Explicitly take over a delivery after a handover becomes effective.

    With no node supplied, the successor named by the handover record is used.
    """
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["done"]:
            raise HTTPException(409, "该投递已办结，不会再次派发")
        context = _handover_context(row)
        if context is None:
            raise HTTPException(409, "该投递没有在途交接")
        eligible = context["successor"]
        if item.actor and not _node_eq(item.actor, eligible):
            raise HTTPException(409, f"只有接手节点 {eligible} 可以接手")
        eligible_at = context["eligible_at"]
        if eligible_at is None or time.time() < eligible_at:
            raise HTTPException(
                409,
                f"接手资格将于 {moment_text(eligible_at) or '生效时刻'} 生效",
            )
        now = time.time()
        current_valid = (
            _node_eq(row["worker"], eligible)
            and (row["expires"] or 0) > now
            and row["token"]
        )
        if current_valid:
            token = row["token"]
            expires = row["expires"]
            reused = True
        else:
            token = uuid4().hex
            expires = now + LEASE_SECONDS
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=?, "
                "reissued_at=?, reissue_count=COALESCE(reissue_count,0)+1 "
                "WHERE id=?",
                (eligible, token, expires, now, job_id),
            )
            reused = False
        return dict(
            id=job_id,
            reference=row["reference"],
            worker=eligible,
            token=token,
            expires=expires,
            handover_id=context["handover_id"],
            eligible_at=eligible_at,
            接手资格生效时刻=moment_text(eligible_at),
            reused=reused,
        )


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")

        now = time.time()
        if row["done"]:
            if receipt.token and row["token"] and receipt.token == row["token"]:
                return _completion(row, duplicate=True)
            if receipt.worker and _node_eq(receipt.worker, _value(row, "completed_by")):
                return _completion(row, duplicate=True)
            raise HTTPException(
                409,
                detail={
                    "message": "该投递已办结，只保留唯一结果",
                    "completion": _completion(row),
                },
            )

        context = _handover_context(row, now=now)
        effective = bool(context and context["effective"])
        role = None
        actor = None

        if context is not None:
            if effective:
                eligible = context["successor"]
                original = context["original"]
                if receipt.token and receipt.token == _value(row, "original_token"):
                    _record_handover_receipt(
                        conn,
                        handover_id=context["handover_id"],
                        job_id=job_id,
                        node=receipt.worker or original,
                        role="原节点",
                        accepted=False,
                        detail="回执迟到，办理资格已转移",
                    )
                    # Keep the audit trail even though the receipt is refused.
                    conn.commit()
                    raise HTTPException(
                        409,
                        detail={
                            "message": (
                                f"原节点回执迟到，接手资格已于 "
                                f"{moment_text(context['eligible_at'])} 生效，"
                                f"由 {eligible} 办理"
                            ),
                            "responsible": eligible,
                            "eligible_at": context["eligible_at"],
                        },
                    )

                if _node_eq(row["worker"], eligible) and receipt.token and receipt.token == row["token"]:
                    actor = row["worker"]
                    role = "接班节点"
                elif receipt.worker and _node_eq(receipt.worker, eligible):
                    actor = eligible
                    role = "接班节点"
                    if receipt.token and row["token"] and receipt.token != row["token"]:
                        raise HTTPException(409, "租约凭据与接手节点不一致")
                elif receipt.worker and _node_eq(receipt.worker, original):
                    _record_handover_receipt(
                        conn,
                        handover_id=context["handover_id"],
                        job_id=job_id,
                        node=receipt.worker,
                        role="原节点",
                        accepted=False,
                        detail="交接已生效，原节点不再具备办理资格",
                    )
                    conn.commit()
                    raise HTTPException(
                        409,
                        detail={
                            "message": f"交接已生效，办理资格已转由 {eligible} 承担",
                            "responsible": eligible,
                            "eligible_at": context["eligible_at"],
                        },
                    )
                else:
                    raise HTTPException(
                        409,
                        detail={
                            "message": f"只有接手节点 {eligible} 可以确认该投递",
                            "responsible": eligible,
                            "eligible_at": context["eligible_at"],
                        },
                    )
            else:
                # Before the switch instant the original lease remains valid.
                if receipt.worker and _node_eq(receipt.worker, context["successor"]):
                    raise HTTPException(
                        409,
                        f"接手资格将于 {moment_text(context['eligible_at']) or '生效时刻'} 生效",
                    )
                if not receipt.token or receipt.token != row["token"]:
                    raise HTTPException(409, "租约已失效，重新领取后确认")
                if receipt.worker and not _node_eq(receipt.worker, row["worker"]):
                    raise HTTPException(409, "租约凭据与执行节点不一致")
                if (row["expires"] or 0) <= now:
                    raise HTTPException(409, "租约已失效，重新领取后确认")
                actor = row["worker"]
                role = "原节点"
        else:
            if not receipt.token or receipt.token != row["token"]:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            if receipt.worker and not _node_eq(receipt.worker, row["worker"]):
                raise HTTPException(409, "租约凭据与执行节点不一致")
            if (row["expires"] or 0) <= now:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            actor = row["worker"]

        previous_token = row["token"]
        result = receipt.result or "已完成"
        updated = conn.execute(
            "UPDATE deliveries SET done=1, completed_by=?, completed_at=?, result=?, "
            "worker=?, token=CASE WHEN ? THEN token ELSE NULL END, "
            "original_token=COALESCE(original_token, ?) WHERE id=? AND done=0",
            (
                actor,
                now,
                result,
                actor,
                1 if receipt.token else 0,
                previous_token,
                job_id,
            ),
        ).rowcount
        if updated == 0:
            # Another writer completed it first; the first result stands.
            existing = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()
            raise HTTPException(
                409,
                detail={
                    "message": "该投递已办结，只保留唯一结果",
                    "completion": _completion(existing),
                },
            )
        _record_handover_receipt(
            conn,
            handover_id=context["handover_id"] if context else None,
            job_id=job_id,
            node=actor,
            role=role,
            accepted=True,
            detail="办结",
        )
        completed = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        return _completion(completed)


def _completion(row, *, duplicate: bool = False) -> dict[str, Any]:
    return dict(
        id=row["id"],
        reference=row["reference"],
        state="已完成",
        worker=row["worker"],
        completed_by=_value(row, "completed_by"),
        completed_at=_value(row, "completed_at"),
        完成时刻=moment_text(_value(row, "completed_at")),
        责任承担者=_value(row, "completed_by"),
        result=_value(row, "result"),
        handover_id=_value(row, "handover_id"),
        completion_count=1,
        duplicate=duplicate,
        completion={
            "by": _value(row, "completed_by"),
            "at": _value(row, "completed_at"),
            "at_text": moment_text(_value(row, "completed_at")),
            "result": _value(row, "result"),
            "handover_id": _value(row, "handover_id"),
        },
    )


# ---------------------------------------------------------------------------
# Read-only handover views


@router.get("/handovers")
def handover_list():
    from app.services import service_for

    service = service_for("handover")
    result = []
    for row in _handover_rows():
        item = dict(row)
        item["eligibility"] = service.eligibility(row) if service else None
        result.append(item)
    return {"items": result, "total": len(result)}


@router.post("/handovers", status_code=201)
def open_handover(request: HandoverRequest):
    """Register a node handover (and optionally approve it) through the queue API.

    Approval is idempotent and only touches the deliveries currently held by the
    handing-over node.  Deliveries of the same consumer group but other nodes are
    left on their own leases.
    """
    from app.services import service_for

    service = service_for("handover")
    if service is None:  # pragma: no cover - registry is static
        raise HTTPException(500, "节点交接模块未注册")

    if request.handover_id is not None:
        entry = service.get_entry(request.handover_id)
        if entry is None:
            raise HTTPException(404, "节点交接不存在")
    else:
        values = {
            "交出节点": request.original,
            "接手节点": request.successor,
            "生效时刻": request.effective_at,
            "登记编号": request.reference,
            "负责人": request.owner,
            "生效版本": request.version,
            "附注": request.note,
        }
        missing = [
            field for field in service.REQUIRED_FIELDS
            if not str(values.get(field) or "").strip()
        ]
        if missing:
            raise HTTPException(422, detail={"missing": missing})
        entry, _ = service.create_entry(values)
        if entry is None:  # pragma: no cover - guarded by the check above
            raise HTTPException(422, detail={"missing": missing})

    if request.approve and entry.get("status") != "已确认":
        approved, message = service.run_action(entry["id"], "完成交接")
        if approved is None:
            raise HTTPException(409, message)
        entry = approved

    snapshot = handover_snapshot(entry)
    snapshot.update(
        id=entry["id"],
        status=entry.get("status"),
        eligibility=service.eligibility(entry),
        handover=entry,
    )
    return snapshot


@router.post("/handovers/{handover_id}/approve")
def approve_handover(handover_id: int):
    from app.services import service_for

    service = service_for("handover")
    entry = service.get_entry(handover_id) if service else None
    if entry is None:
        raise HTTPException(404, "节点交接不存在")
    if entry.get("status") == "已确认":
        snapshot = handover_snapshot(entry)
        snapshot.update(id=entry["id"], status=entry.get("status"), handover=entry, repeated=True)
        return snapshot
    approved, message = service.run_action(handover_id, "完成交接")
    if approved is None:
        raise HTTPException(409, message)
    snapshot = handover_snapshot(approved)
    snapshot.update(id=approved["id"], status=approved.get("status"), handover=approved)
    return snapshot


@router.post("/handovers/{handover_id}/revoke")
def revoke_handover_endpoint(handover_id: int):
    from app.services import service_for

    service = service_for("handover")
    entry = service.get_entry(handover_id) if service else None
    if entry is None:
        raise HTTPException(404, "节点交接不存在")
    revoked, message = service.run_action(handover_id, "撤回记录")
    if revoked is None:
        raise HTTPException(409, message)
    snapshot = handover_snapshot(revoked)
    snapshot.update(id=revoked["id"], status=revoked.get("status"), handover=revoked)
    return snapshot


@router.get("/handovers/{handover_id}")
@router.get("/handovers/{handover_id}/eligibility")
def handover_detail(handover_id: int):
    handover = next(
        (row for row in _handover_rows() if row.get("id") == handover_id), None
    )
    if handover is None:
        raise HTTPException(404, "节点交接不存在")
    snapshot = handover_snapshot(handover)
    snapshot["id"] = handover_id
    snapshot["status"] = handover.get("status")
    return snapshot


@router.get("/nodes/{node}/eligibility")
def node_eligibility(node: str):
    """Both parties can look up when a node's successor eligibility starts."""
    from app.services import service_for

    service = service_for("handover")
    matches = [
        dict(row)
        for row in _handover_rows()
        if _node_eq(row.get("交出节点"), node) or _node_eq(row.get("接手节点"), node)
    ]
    items = []
    for row in matches:
        item = service.eligibility(row) if service else None
        if item is not None:
            items.append(item)
    return {"node": node, "items": items, "total": len(items)}


@router.get("/jobs/{job_id}/handover-receipts")
def handover_receipts(job_id: int):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        receipts = _receipts_for(conn, job_id)
    context = _handover_context(row)
    return {
        "job": public(row, detail=True),
        "handover": (
            {
                "id": context["handover_id"],
                "original": context["original"],
                "successor": context["successor"],
                "eligible_at": context["eligible_at"],
                "接手资格生效时刻": moment_text(context["eligible_at"]),
                "effective": context["effective"],
            }
            if context
            else None
        ),
        "receipts": receipts,
    }
