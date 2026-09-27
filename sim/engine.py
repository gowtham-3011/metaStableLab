"""A minimal, deterministic discrete-event engine.

Determinism rules:
  * events at the same time run in the order they were scheduled (a
    sequence number breaks ties, never object identity or hashing);
  * every random draw comes from a named stream seeded from (seed, name), so
    adding a new stream does not shift the numbers any other stream draws.
Given the same seed and config, a run produces bit-identical output.
"""

from __future__ import annotations

import heapq
import random
from typing import Any, Callable


class Timer:
    """Handle to a scheduled event; cancel() makes it a no-op when popped.

    (Rejected alternative: removing the event from the heap, which is O(n).
    Lazy cancellation is O(1) and standard for event engines.)
    """

    __slots__ = ("cancelled",)

    def __init__(self) -> None:
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


class Simulator:
    """Event loop with simulated time in seconds."""

    def __init__(self, seed: int) -> None:
        self.seed = int(seed)
        self.now = 0.0
        self._heap: list[tuple[float, int, Timer, Callable[..., Any], tuple[Any, ...]]] = []
        self._seq = 0
        self._streams: dict[str, random.Random] = {}

    def rng(self, name: str) -> random.Random:
        """Independent, reproducible random stream for one purpose."""
        r = self._streams.get(name)
        if r is None:
            # str seeds are hashed with SHA-512 by random.seed: stable across
            # runs and machines, and unaffected by PYTHONHASHSEED.
            r = random.Random(f"{self.seed}:{name}")
            self._streams[name] = r
        return r

    def at(self, t: float, fn: Callable[..., Any], *args: Any) -> Timer:
        """Schedule fn(*args) at absolute time t (never in the past)."""
        timer = Timer()
        heapq.heappush(self._heap, (max(t, self.now), self._seq, timer, fn, args))
        self._seq += 1
        return timer

    def after(self, dt: float, fn: Callable[..., Any], *args: Any) -> Timer:
        return self.at(self.now + dt, fn, *args)

    def every(self, period: float, fn: Callable[[], Any], start: float = 0.0) -> None:
        """Call fn at start, start+period, ... for as long as the sim runs."""
        def tick() -> None:
            fn()
            self.after(period, tick)
        self.at(start, tick)

    def run(self, until: float) -> None:
        heap = self._heap
        while heap and heap[0][0] <= until:
            t, _, timer, fn, args = heapq.heappop(heap)
            if timer.cancelled:
                continue
            self.now = t
            fn(*args)
        self.now = max(self.now, until)
