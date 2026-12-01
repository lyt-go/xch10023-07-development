"""Time helpers shared by dispatch leases and node handovers.

Business records keep human-readable moments (for example ``2026-12-01 10:00``
or a bare switch time ``10:00``), while eligibility checks need a numeric
instant.  Parsing is intentionally forgiving: an unparseable business moment is
treated as "not scheduled" rather than silently becoming effective.
"""
from __future__ import annotations

from datetime import datetime, timezone
import time


_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y年%m月%d日 %H:%M:%S",
    "%Y年%m月%d日 %H:%M",
)
_CLOCK_FORMATS = ("%H:%M:%S", "%H:%M")


def parse_moment(value: object, *, now: float | None = None) -> float | None:
    """Return an epoch second for a business moment, or ``None``.

    ``HH:MM`` values are anchored to the local calendar day, which matches how
    operators enter a switch time such as ``10:00``.
    """
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)

    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        pass

    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        parsed = None
    if parsed is not None:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    for fmt in _FORMATS:
        try:
            parsed = datetime.strptime(text, fmt)
        except ValueError:
            continue
        return parsed.replace(tzinfo=timezone.utc).timestamp()

    anchor = datetime.fromtimestamp(now if now is not None else time.time(), timezone.utc)
    for fmt in _CLOCK_FORMATS:
        try:
            clock = datetime.strptime(text, fmt).time()
        except ValueError:
            continue
        return datetime.combine(anchor.date(), clock, tzinfo=timezone.utc).timestamp()
    return None


def moment_text(epoch: float | None) -> str | None:
    """Render an epoch second in the same wall-clock form used by the UI."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
