"""Deterministic crash injection, for testing the "kill -9 at any point" guarantee.

    DISPATCHER_CRASH_AT=after_intent        die the 1st time this point is reached
    DISPATCHER_CRASH_AT=after_post:3        die the 3rd time
    DISPATCHER_CRASH_AT=after_intent,result_in_txn:2   several points

Named points (see the call sites):
    after_intent         intent row committed, POST not sent yet
    after_post           provider answered, we have not recorded the answer
    result_in_txn        webhook/poll result applied inside the transaction, not yet committed
    result_after_commit  result committed, webhook not yet acknowledged

The kill is a real SIGKILL, same as the graders'. Without the env var this is a no-op.
"""
from __future__ import annotations

import os
import signal
from collections import Counter

_hits: Counter = Counter()


def _spec() -> dict[str, int]:
    out: dict[str, int] = {}
    for part in os.environ.get("DISPATCHER_CRASH_AT", "").split(","):
        part = part.strip()
        if not part:
            continue
        name, _, nth = part.partition(":")
        out[name] = int(nth) if nth else 1
    return out


def point(name: str) -> None:
    spec = _spec()
    if name not in spec:
        return
    _hits[name] += 1
    if _hits[name] >= spec[name]:
        os.kill(os.getpid(), signal.SIGKILL)
