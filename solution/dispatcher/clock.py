"""Clocks. All business rules run on the provider's *simulated* time, never the machine clock.

SimClock reproduces the provider's formula locally:
    sim_now = sim_epoch + (time.time() - real_epoch) * speed
so we don't have to poll /v1/clock. FakeClock is for tests.
"""
from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    speed: float

    def ts(self) -> float:
        """Current simulated time as seconds since the Unix epoch."""


class SimClock:
    def __init__(self, sim_epoch_ts: float, real_epoch: float, speed: float):
        self.sim_epoch_ts = sim_epoch_ts
        self.real_epoch = real_epoch
        self.speed = speed

    def ts(self) -> float:
        return self.sim_epoch_ts + (time.time() - self.real_epoch) * self.speed


class FakeClock:
    def __init__(self, start_ts: float, speed: float = 1.0):
        self._ts = start_ts
        self.speed = speed

    def ts(self) -> float:
        return self._ts

    def set(self, ts: float) -> None:
        self._ts = ts

    def advance(self, seconds: float) -> None:
        self._ts += seconds
