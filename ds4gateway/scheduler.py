"""Weighted fair queuing over a capacity-limited backend.

Stride scheduling decides whose queued request gets each available slot: each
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

Capacity is normally the static `capacity` value, but admission.py can
install `capacity_fn` to shrink (never grow past `capacity`) the effective
lane count as backend memory telemetry demands; see `_capacity_now`.
"""

import asyncio
from collections import deque

_STRIDE_BASE = 10000.0


class QueueFull(Exception):
    pass


class QueueTimeout(Exception):
    pass


class _Ticket:
    """Opaque acquisition lease.  Only identity is meaningful to callers."""

    __slots__ = ("event", "abandoned", "convo_key", "user", "exclusive")

    def __init__(self, user: str, convo_key: str | None = None,
                 exclusive: bool = False):
        self.event = asyncio.Event()
        self.abandoned = False
        self.convo_key = convo_key
        self.user = user
        self.exclusive = exclusive


class FairScheduler:
    def __init__(self, weights: dict[str, float] | None = None, default_weight: float = 1,
                 sticky_extra_turns: int = 2, max_queued_per_user: int = 4,
                 queue_timeout_s: float = 600, affinity_extra_turns: int = 2,
                 capacity: int = 1, capacity_fn=None):
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        self.weights = dict(weights or {})
        self.default_weight = default_weight
        self.sticky_extra = sticky_extra_turns
        self.affinity_extra = affinity_extra_turns
        self.max_queued = max_queued_per_user
        self.timeout = queue_timeout_s
        self.capacity = capacity
        # optional callable returning the current dynamic lane count (see
        # admission.py); always clamped to [1, capacity] so a policy bug
        # can shrink concurrency but never exceed the static ceiling
        self.capacity_fn = capacity_fn
        self._queues: dict[str, deque[_Ticket]] = {}
        self._passes: dict[str, float] = {}
        self._vtime = 0.0
        self._active: dict[_Ticket, str] = {}
        self._active_convos: set[str] = set()
        self._exclusive_active: _Ticket | None = None
        self._draining = False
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

    def clear_slot_affinity(self):
        """Forget slot residency after the serving backend is replaced."""
        self._slot_convo.clear()

    def _eligible(self, ticket: _Ticket, exclusive: bool) -> bool:
        if ticket.abandoned or ticket.exclusive != exclusive:
            return False
        return ticket.convo_key is None or ticket.convo_key not in self._active_convos

    def _head_ticket(self, user: str, exclusive: bool = False) -> _Ticket | None:
        for t in self._queues.get(user, ()):
            if self._eligible(t, exclusive):
                return t
        return None

    def _head_key(self, user: str, exclusive: bool = False) -> str | None:
        ticket = self._head_ticket(user, exclusive)
        return ticket.convo_key if ticket else None

    def weight(self, user: str) -> float:
        return max(float(self.weights.get(user, self.default_weight)), 0.001)

    def _pick(self, exclusive: bool = False) -> str | None:
        self._pick_was_affinity = False
        pending = [u for u in self._queues if self._head_ticket(u, exclusive)]
        if not pending:
            return None
        if (self._last_user in pending and len(pending) > 1
                and self._sticky_used < self.sticky_extra):
            return self._last_user
        strict = min(pending, key=lambda u: self._passes.get(u, self._vtime))
        if self.affinity_extra > 0 and self._affinity_used < self.affinity_extra:
            resident = set(self._slot_convo.values())
            if resident:
                affine = [u for u in pending
                          if self._head_key(u, exclusive) in resident]
                if affine and strict not in affine:
                    self._pick_was_affinity = True
                    return min(affine,
                               key=lambda u: self._passes.get(u, self._vtime))
        return strict

    def _has_pending_exclusive(self) -> bool:
        return any(self._head_ticket(user, True) is not None
                   for user in self._queues)

    def _grant(self, user: str, ticket: _Ticket):
        self._sticky_used = self._sticky_used + 1 if user == self._last_user else 0
        self._affinity_used = (self._affinity_used + 1
                               if self._pick_was_affinity else 0)
        self._vtime = self._passes.get(user, self._vtime)
        self._passes[user] = self._vtime + _STRIDE_BASE / self.weight(user)
        self._queues[user].remove(ticket)
        self._active[ticket] = user
        if ticket.convo_key is not None:
            self._active_convos.add(ticket.convo_key)
        self._last_user = user
        ticket.event.set()

    def _capacity_now(self) -> int:
        if self.capacity_fn is None:
            return self.capacity
        return min(self.capacity, max(1, int(self.capacity_fn())))

    def notify_capacity(self):
        """Re-check dispatch after the dynamic capacity_fn value changes."""
        self._maybe_dispatch()

    def _maybe_dispatch(self):
        if self._exclusive_active is not None:
            return

        if self._draining:
            if self._active:
                return
            user = self._pick(exclusive=True)
            if user is None:
                self._draining = False
            else:
                ticket = self._head_ticket(user, True)
                assert ticket is not None
                self._grant(user, ticket)
                self._exclusive_active = ticket
                return

        while len(self._active) < self._capacity_now():
            user = self._pick()
            if user is None:
                return
            ticket = self._head_ticket(user)
            assert ticket is not None
            self._grant(user, ticket)

    async def _acquire(self, user: str, convo_key: str | None,
                       exclusive: bool, max_queued: int | None = None,
                       timeout: float | None = None) -> _Ticket:
        limit = self.max_queued if max_queued is None else max_queued
        q = self._queues.setdefault(user, deque())
        if not q:
            # returning/new user starts at current virtual time, not zero,
            # so an idle user can't build up infinite priority
            self._passes[user] = max(self._passes.get(user, 0.0), self._vtime)
        ticket = _Ticket(user, convo_key, exclusive)
        q.append(ticket)
        if exclusive:
            self._draining = True
        # Dispatch FIRST, then apply the depth limit to whoever is still
        # waiting. The old order (check, then dispatch) would make limit=0 --
        # "take a free lane or fail immediately", which is what agent clients
        # want -- reject even a completely idle backend. _grant removes granted
        # tickets from q, so what remains here is exactly the wait queue.
        self._maybe_dispatch()
        if not ticket.event.is_set() and sum(not t.abandoned for t in q) > limit:
            q.remove(ticket)
            if exclusive and not self._has_pending_exclusive():
                self._draining = False
                self._maybe_dispatch()
            raise QueueFull(user)
        try:
            await asyncio.wait_for(ticket.event.wait(),
                                   self.timeout if timeout is None else timeout)
        except asyncio.TimeoutError:
            if ticket in self._active:
                self.release(ticket)
            else:
                ticket.abandoned = True
                if exclusive and not self._has_pending_exclusive():
                    self._draining = False
                self._maybe_dispatch()
            raise QueueTimeout(user)
        except asyncio.CancelledError:
            if ticket in self._active:
                self.release(ticket)
            else:
                ticket.abandoned = True
                if exclusive and not self._has_pending_exclusive():
                    self._draining = False
                self._maybe_dispatch()
            raise
        return ticket

    async def acquire(self, user: str, convo_key: str | None = None,
                      max_queued: int | None = None,
                      timeout: float | None = None) -> _Ticket:
        """Acquire capacity and return the exact opaque lease to release.

        ``max_queued`` / ``timeout`` override the per-scheduler defaults for
        this one call, letting the caller give a client class shallower
        queueing than interactive users (see identity.AGENT_CLASS) without
        every user needing its own scheduler.

        ``__swap__`` remains the reserved backend-swap user and acquires the
        scheduler exclusively, preserving the existing backend integration.
        """
        return await self._acquire(user, convo_key, exclusive=user == "__swap__",
                                   max_queued=max_queued, timeout=timeout)

    def ensure_weight(self, user: str, weight: float):
        """Set a stride weight for `user` unless one is already configured.

        Agent identities are derived at request time, so they can't be listed
        in config; this registers the class default on first sight while
        leaving any explicit config or /admin/weights override untouched.
        """
        self.weights.setdefault(user, weight)

    def free_lanes(self) -> int:
        """Lanes admittable right now — the capacity hint agent clients get."""
        return max(0, self._capacity_now() - len(self._active))

    async def acquire_exclusive(self, user: str = "__swap__") -> _Ticket:
        """Drain active work, then grant one exclusive backend lease."""
        return await self._acquire(user, None, exclusive=True)

    def release(self, lease: _Ticket | str):
        """Release an acquired lease.

        Passing a user string is retained for capacity-1 callers.  It is
        rejected when that user has multiple active leases because only the
        request holding the exact lease can safely release its conversation.
        """
        if isinstance(lease, str):
            matches = [t for t, user in self._active.items() if user == lease]
            if not matches:
                return
            if len(matches) != 1:
                raise ValueError("release requires the exact lease when a user has multiple active requests")
            lease = matches[0]
        if not isinstance(lease, _Ticket) or lease not in self._active:
            raise ValueError("unknown or already released scheduler lease")

        del self._active[lease]
        if lease.convo_key is not None:
            self._active_convos.remove(lease.convo_key)
        if self._exclusive_active is lease:
            self._exclusive_active = None
            self._draining = self._has_pending_exclusive()
        self._maybe_dispatch()

    def status(self) -> dict:
        active_users = list(self._active.values())
        out = {
            "busy_user": active_users[0] if len(active_users) == 1 else None,
            "active": active_users,
            "capacity": self.capacity,
            "draining": self._draining,
            "queued": {u: sum(not t.abandoned for t in q)
                       for u, q in self._queues.items()
                       if any(not t.abandoned for t in q)},
            "resident_slots": {s: k[:8] for s, k in self._slot_convo.items()},
        }
        if self.capacity_fn is not None:
            out["allowed"] = self._capacity_now()
        return out
