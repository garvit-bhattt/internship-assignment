"""Pure scheduling rules: calling windows, retry delays, "what happens to a lead next".

Nothing in here touches the clock, the network or the database. Every function takes
timestamps (seconds since the Unix epoch, in *provider simulated time*) as arguments, so the
whole module can be tested with plain numbers.

Rules implemented here: R1 (windows), R5 (retry delays), R6 (callback timing + priority
classes), R7 (terminal dispositions) and the "exhausted" half of R9.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional

IST = timezone(timedelta(hours=5, minutes=30))
DAY_NAMES = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")  # index == datetime.weekday()
ALL_DAYS = frozenset(range(7))

TERMINAL_DISPOSITIONS = frozenset({"interested", "not_interested", "wrong_number", "dnd"})

# Priority classes (R6): due callbacks go before retries, retries before fresh leads.
KLASS_CALLBACK = 0
KLASS_RETRY = 1
KLASS_FRESH = 2

# "never" for a lead whose campaign window can never open. Finite so SQLite stores it as REAL.
NEVER = 1e18


# --------------------------------------------------------------------------- windows
@dataclass(frozen=True)
class Window:
    """Daily calling window, half-open: [start, end) on the listed weekdays, in IST."""

    start: time
    end: time
    days: frozenset[int] = ALL_DAYS


def _hhmm(s: str) -> time:
    h, m = s.split(":")
    return time(int(h), int(m))


def window_from_dict(d: dict) -> Window:
    days = frozenset(DAY_NAMES.index(x.lower()) for x in d["days"]) if "days" in d else ALL_DAYS
    return Window(_hhmm(d["start"]), _hhmm(d["end"]), days)


def intersect(a: Window, b: Window) -> Window:
    """The hours/days that are inside both windows (campaign window AND regulatory window)."""
    return Window(max(a.start, b.start), min(a.end, b.end), a.days & b.days)


def to_dt(ts: float) -> datetime:
    return datetime.fromtimestamp(ts, IST)


def _bounds(day: date, win: Window) -> tuple[datetime, datetime]:
    return (datetime.combine(day, win.start, tzinfo=IST),
            datetime.combine(day, win.end, tzinfo=IST))


def is_open(ts: float, win: Window, margin_s: float = 0.0) -> bool:
    """True if a call may be *started* at `ts`.

    `margin_s` shrinks the window at the closing end only: we refuse to start a call in the last
    `margin_s` seconds, because the request takes real time to reach the provider and the
    provider judges the window at *its* arrival time. (We are never early, only ever late, so no
    margin is needed at the opening end.)
    """
    dt = to_dt(ts)
    if dt.weekday() not in win.days:
        return False
    start, end = _bounds(dt.date(), win)
    return start <= dt < end - timedelta(seconds=margin_s)


def default_close_margin(speed: float) -> float:
    """Seconds before a window closes in which we stop *starting* calls.

    It has to cover the real time a request spends in flight, which is `speed` times larger in
    simulated seconds, so it grows with the clock speed. It is capped below 60 s on purpose:
    callbacks are minute-aligned, and a margin of 60 s or more would push a callback due in the
    window's final minute to the next day. The provider tolerates 120 s of skew on top of this.
    """
    return min(45.0, max(15.0, 0.03 * speed))


def next_open(ts: float, win: Window, margin_s: float = 0.0) -> Optional[float]:
    """Earliest instant >= ts at which a call may be started; None if the window never opens."""
    dt = to_dt(ts)
    for offset in range(0, 8):
        day = dt.date() + timedelta(days=offset)
        if day.weekday() not in win.days:
            continue
        start, end = _bounds(day, win)
        end = end - timedelta(seconds=margin_s)
        if end <= start:
            continue
        if offset == 0:
            if dt < start:
                return start.timestamp()
            if dt < end:
                return ts
            continue
        return start.timestamp()
    return None


# --------------------------------------------------------------------------- retries
@dataclass(frozen=True)
class RetryPolicy:
    """Minutes to wait after a call that did not connect (R5), measured from `ended_at`."""

    no_answer_minutes: float = 60
    busy_minutes: float = 60
    failed_minutes: float = 15

    def delay_s(self, status: str) -> float:
        minutes = {"no_answer": self.no_answer_minutes,
                   "busy": self.busy_minutes,
                   "failed": self.failed_minutes}.get(status, self.no_answer_minutes)
        return minutes * 60.0


# --------------------------------------------------------------------------- what next?
@dataclass(frozen=True)
class NextStep:
    """Outcome of an ended call for its lead.

    final is "completed" or "exhausted" when the lead is done. Otherwise the lead goes back to
    pending, in priority class `klass`, and may be dialled from `due_at` (already moved to the
    next window opening if needed).
    """

    final: Optional[str]
    klass: int = KLASS_FRESH
    due_at: float = 0.0


def decide_next(*, status: str, disposition: Optional[str], callback_at: Optional[float],
                ended_at: float, attempts: int, max_attempts: int, policy: RetryPolicy,
                window: Window, margin_s: float = 0.0) -> NextStep:
    """Decide what happens to a lead after one of its calls ended.

    `attempts` counts the call that just ended. Order matters: a terminal disposition beats
    "attempts used up" (R9 precedence: completed > exhausted).
    """
    if disposition in TERMINAL_DISPOSITIONS:
        return NextStep("completed")
    if attempts >= max_attempts:
        return NextStep("exhausted")

    if disposition == "callback_requested":
        not_before = max(callback_at if callback_at is not None else ended_at, ended_at)
        klass = KLASS_CALLBACK
    else:
        not_before = ended_at + policy.delay_s(status)
        klass = KLASS_RETRY
    due = next_open(not_before, window, margin_s)
    return NextStep(None, klass, due if due is not None else NEVER)


def priority_key(klass: int, due_at: float, seq: int, campaign_id: str, lead_id: str) -> tuple:
    """Sort key for dialling order among leads that are due: callbacks, then retries, then fresh;
    within a class the one that has waited longest goes first. The SQL ORDER BY in the store
    mirrors this and a test keeps the two in sync."""
    return (klass, due_at, seq, campaign_id, lead_id)
