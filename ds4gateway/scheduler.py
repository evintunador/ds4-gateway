"""Weighted fair queuing over a serial backend.

ds4-server executes one request at a time (single graph worker), so fairness
means deciding whose queued request goes next. Stride scheduling: each
dispatch charges the user pass-value inversely proportional to their weight,
and the lowest pass goes next. A bounded stickiness bonus lets the same user
take a couple of consecutive turns to exploit ds4-server's single shared KV
prefix cache before the scheduler rotates.

Slot affinity (multi-session backends): ds4-server reports which live KV slot
served each request via the X-DS4-Slot response header; the gateway maps each
conversation (hash of its opening messages) to its slot. When choosing the
next user, a bounded affinity bonus prefers a request whose conversation is
already resident, avoiding an evict-store + restore round-trip on the
backend. Like stickiness, the bonus is bounded by consecutive uses so
non-resident requests cannot starve.
"""

import asyncio
from collections import deque

_STRIDE_BASE = 10000.0


class QueueFull(Exception):
    pass


class QueueTimeout(Exception):
    pass


class _Ticket:
    __slots__ = ("event", "abandoned", "convo_key")

    def __init__(self, convo_key: str | None = None):
        self.event = asyncio.Event()
        self.abandoned = False
        self.convo_key = convo_key


class FairScheduler:
    def __init__(self, weights: dict[str, float] | None = None, default_weight: float = 1,
                 sticky_extra_turns: int = 2, max_queued_per_user: int = 4,
                 queue_timeout_s: float = 600, affinity_extra_turns: int = 2):
        self.weights = dict(weights or {})
        self.default_weight = default_weight
        self.sticky_extra = sticky_extra_turns
        self.affinity_extra = affinity_extra_turns
        self.max_queued = max_queued_per_user
        self.timeout = queue_timeout_s
        self._queues: dict[str, deque[_Ticket]] = {}
        self._passes: dict[str, float] = {}
        self._vtime = 0.0
        self._busy_user: str | None = None
        self._last_user: str | None = None
        self._sticky_used = 0
        self._affinity_used = 0
        self._pick_was_affinity = False
        self._slot_convo: dict[int, str] = {}

    def note_slot(self, slot: int, convo_key: str):
        """Record that convo_key's live KV now occupies backend slot `slot`."""
        for s, k in list(self._slot_convo.items()):
            if k == convo_key and s != slot:
                del self._slot_convo[s]
        self._slot_convo[slot] = convo_key

    def _head_key(self, user: str) -> str | None:
        for t in self._queues.get(user, ()):
            if not t.abandoned:
                return t.convo_key
        return None

    def weight(self, user: str) -> float:
        return max(float(self.weights.get(user, self.default_weight)), 0.001)

    def _pick(self) -> str | None:
        self._pick_was_affinity = False
        pending = [u for u, q in self._queues.items() if q]
        if not pending:
            return None
        if (self._last_user in pending and len(pending) > 1
                and self._sticky_used < self.sticky_extra):
            return self._last_user
        strict = min(pending, key=lambda u: self._passes.get(u, self._vtime))
        if self.affinity_extra > 0 and self._affinity_used < self.affinity_extra:
            resident = set(self._slot_convo.values())
            if resident:
                affine = [u for u in pending if self._head_key(u) in resident]
                if affine and strict not in affine:
                    self._pick_was_affinity = True
                    return min(affine,
                               key=lambda u: self._passes.get(u, self._vtime))
        return strict

    def _maybe_dispatch(self):
        while self._busy_user is None:
            user = self._pick()
            if user is None:
                return
            self._sticky_used = self._sticky_used + 1 if user == self._last_user else 0
            self._affinity_used = (self._affinity_used + 1
                                   if self._pick_was_affinity else 0)
            self._vtime = self._passes.get(user, self._vtime)
            self._passes[user] = self._vtime + _STRIDE_BASE / self.weight(user)
            q = self._queues[user]
            while q:
                ticket = q.popleft()
                if not ticket.abandoned:
                    self._busy_user = user
                    self._last_user = user
                    ticket.event.set()
                    return
            # queue held only abandoned tickets; loop and pick again

    async def acquire(self, user: str, convo_key: str | None = None):
        q = self._queues.setdefault(user, deque())
        if len(q) >= self.max_queued:
            raise QueueFull(user)
        if not q:
            # returning/new user starts at current virtual time, not zero,
            # so an idle user can't build up infinite priority
            self._passes[user] = max(self._passes.get(user, 0.0), self._vtime)
        ticket = _Ticket(convo_key)
        q.append(ticket)
        self._maybe_dispatch()
        try:
            await asyncio.wait_for(ticket.event.wait(), self.timeout)
        except asyncio.TimeoutError:
            ticket.abandoned = True
            raise QueueTimeout(user)

    def release(self, user: str):
        if self._busy_user == user:
            self._busy_user = None
            self._maybe_dispatch()

    def status(self) -> dict:
        return {
            "busy_user": self._busy_user,
            "queued": {u: len(q) for u, q in self._queues.items() if q},
            "resident_slots": {s: k[:8] for s, k in self._slot_convo.items()},
        }
