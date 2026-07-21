"""Dynamic lane admission: how many concurrent decode slots to let the
scheduler fill, computed from the engine's own telemetry instead of a fixed
number.

Why this exists: `[scheduler] capacity` used to be the number of lanes the
gateway would admit, full stop. But the backend's actual dirty footprint
depends on how DEEP each live conversation's compressed KV has grown
(comp_alloc_bytes), not just how many slots are touched — a handful of
long-running conversations can cost far more RAM than the same slot count
early in the session. Chasing a config edit every time traffic patterns
change doesn't scale, so the gateway instead polls `GET /v1/slots` on the
engine and admits only as many additional lanes as the CURRENT footprint has
headroom for, budgeted against the watchdog's `model_footprint_mb` knob
(read live — that owner setting is the single source of truth for the
ceiling, never copied). Goal ordering is never trip the watchdog > serve
capacity: every estimate is a worst case, and any doubt or telemetry problem
rounds down, never up. `[scheduler] capacity` remains the CEILING this
policy can never exceed, and `enabled = false` restores the old static
behavior outright (rollback lever).

Older engine builds (or the --ssd-streaming swap stopgap) don't expose this
endpoint, or expose it with batching disabled; both cases mean "one lane,
deterministically" rather than a guess. The telemetry never carries
conversation content — just slot bookkeeping (position, byte counts) — and
`info()` must keep it that way.
"""

import asyncio
import time

import aiohttp

_MB = 1024 * 1024
_POLL_TIMEOUT_S = 4
_MAX_CONSECUTIVE_FAILURES = 3


def _slot_reserve_mb(slot: dict, slot_seed_mb: float, lane_reserve_min_mb: float) -> float:
    """Worst-case dirty RAM one more admission touching this slot could cost."""
    if not slot.get("created"):
        reserve = slot_seed_mb
    else:
        alloc = slot.get("comp_alloc_bytes", 0) or 0
        cap = slot.get("comp_cap_bytes", alloc) or alloc
        next_step = max(min(2 * alloc, cap) - alloc, 0)
        reserve = next_step / _MB
    return max(reserve, lane_reserve_min_mb)


def compute_allowed(telemetry: dict, budget_mb: float, ceiling: int,
                    slot_seed_mb: float, lane_reserve_min_mb: float) -> tuple[int, dict]:
    """Pure function: telemetry + budget -> (lanes to admit, display info).

    cap is min(ceiling, engine lane_cap, engine sessions) — the policy never
    proposes more lanes than the engine or the static config allow. Within
    that cap, allowed is the largest n such that the n LARGEST per-slot
    reserves still fit under headroom: admitting n lanes means any n slots
    (not necessarily the cheapest ones) could be the next to grow, so the
    worst n reserves are the ones that must fit. Always floors at 1 — a
    stalled or shrunk policy still serves serially rather than shedding.
    """
    footprint_mb = (telemetry.get("phys_footprint_bytes", 0) or 0) / _MB
    if footprint_mb <= 0:
        # the engine couldn't measure itself (non-Apple build): unknown
        # footprint means unknown headroom, and unknown rounds down to serial
        return 1, {"footprint_mb": None, "budget_mb": round(budget_mb, 1),
                   "headroom_mb": None, "reserves_mb": [], "cap": 1}
    headroom_mb = budget_mb - footprint_mb
    sessions = telemetry.get("sessions") or ceiling
    lane_cap = telemetry.get("lane_cap") or ceiling
    cap = max(1, min(ceiling, lane_cap, sessions))

    slots = telemetry.get("slots") or []
    reserves = [_slot_reserve_mb(s, slot_seed_mb, lane_reserve_min_mb) for s in slots]
    # A short slot list must not look cheaper than it is: pad any missing
    # entries as uncreated slots rather than assuming they cost nothing.
    while len(reserves) < cap:
        reserves.append(max(slot_seed_mb, lane_reserve_min_mb))
    reserves_sorted = sorted(reserves, reverse=True)

    allowed = 1
    if telemetry.get("batching", True):
        for n in range(cap, 0, -1):
            if sum(reserves_sorted[:n]) <= headroom_mb:
                allowed = n
                break
    allowed = max(1, min(allowed, cap))

    info = {
        "footprint_mb": round(footprint_mb, 1),
        "budget_mb": round(budget_mb, 1),
        "headroom_mb": round(headroom_mb, 1),
        "reserves_mb": [round(r, 1) for r in reserves_sorted],
        "cap": cap,
    }
    return allowed, info


class AdmissionPolicy:
    def __init__(self, gateway, poll_interval_s: float = 5,
                 budget_fraction: float = 0.85, slot_seed_mb: float = 600,
                 lane_reserve_min_mb: float = 1024):
        self.gw = gateway
        self.poll_interval = poll_interval_s
        self.budget_fraction = budget_fraction
        self.slot_seed_mb = slot_seed_mb
        self.lane_reserve_min_mb = lane_reserve_min_mb
        self.allowed = 1  # cautious until the first successful poll
        self._telemetry_ok = False
        self._no_endpoint = False
        self._consecutive_failures = 0
        self._last_poll_at: float | None = None
        self._last_compute: dict = {}
        self._last_slots: list[dict] = []

    async def run(self):
        while True:
            await asyncio.sleep(self.poll_interval)
            try:
                await self._poll()
            except Exception as e:
                print(f"[admission] poll error: {e}")

    async def _poll(self):
        model = self.gw.model
        if model.active.state != "running":
            self.allowed = 1
            return

        ceiling = self.gw.sched.capacity
        # read the watchdog's owner knob live every cycle: it is the single
        # source of truth for the memory ceiling, never copied at init
        budget_mb = self.budget_fraction * self.gw.watchdog.model_limit
        url = f"{model.active.base_url}/v1/slots"
        try:
            timeout = aiohttp.ClientTimeout(total=_POLL_TIMEOUT_S)
            async with self.gw.session.get(url, timeout=timeout) as r:
                if r.status == 404:
                    # deterministic, not a transient failure: this engine
                    # build has no telemetry, so admit exactly one lane
                    self._no_endpoint = True
                    self._telemetry_ok = False
                    self._consecutive_failures = 0
                    self._last_poll_at = time.time()
                    self.allowed = 1
                    return
                r.raise_for_status()
                telemetry = await r.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            self._consecutive_failures += 1
            self._telemetry_ok = False
            self._last_poll_at = time.time()
            # when uncertain, admit less: keep riding the last known value
            # briefly (a poll or two of noise shouldn't collapse concurrency)
            # but give up and go serial once failures are no longer transient
            if self._consecutive_failures > _MAX_CONSECUTIVE_FAILURES:
                self.allowed = 1
            print(f"[admission] telemetry poll failed ({self._consecutive_failures}): {e}")
            return

        self._no_endpoint = False
        self._telemetry_ok = True
        self._consecutive_failures = 0
        self._last_poll_at = time.time()
        allowed, compute_info = compute_allowed(
            telemetry, budget_mb, ceiling, self.slot_seed_mb, self.lane_reserve_min_mb)
        self._last_compute = compute_info
        self._last_slots = telemetry.get("slots") or []
        increased = allowed > self.allowed
        self.allowed = allowed
        if increased:
            # more room opened up: kick the scheduler so anything already
            # queued dispatches promptly instead of waiting for new arrivals
            self.gw.sched.notify_capacity()

    def info(self) -> dict:
        slots = [{
            "id": s.get("id"),
            "created": s.get("created"),
            "reserved": s.get("reserved"),
            "pos": s.get("pos"),
            "comp_alloc_mb": round((s.get("comp_alloc_bytes", 0) or 0) / _MB, 1),
        } for s in self._last_slots]
        out = {
            "enabled": True,
            "allowed": self.allowed,
            "ceiling": self.gw.sched.capacity,
            "telemetry_ok": self._telemetry_ok,
            "no_endpoint": self._no_endpoint,
            "consecutive_failures": self._consecutive_failures,
            "last_poll_age_s": (round(time.time() - self._last_poll_at, 1)
                                if self._last_poll_at is not None else None),
            "slots": slots,
        }
        out.update(self._last_compute)
        return out
