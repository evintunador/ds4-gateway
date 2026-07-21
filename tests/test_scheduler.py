"""Unit tests for FairScheduler slot affinity (no HTTP, no model).

Run:  uv run python tests/test_scheduler.py
"""

import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ds4gateway.admission import compute_allowed  # noqa: E402
from ds4gateway.scheduler import FairScheduler  # noqa: E402
from ds4gateway.server import (Gateway, _convo_key,  # noqa: E402
                               _scheduler_from_config)
import ds4gateway.server as server_module  # noqa: E402
from ds4gateway.watchdog import Watchdog  # noqa: E402
import ds4gateway.watchdog as watchdog_module  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ok  {name}")
    else:
        FAIL += 1
        print(f"FAIL  {name}  {detail}")


async def hold(sched, user, key, order, hold_s=0.01):
    lease = await sched.acquire(user, key)
    order.append(user)
    await asyncio.sleep(hold_s)
    sched.release(lease)


async def queue_three(sched, order, users):
    """Occupy the scheduler, queue three users with forced pass values,
    then run to completion and return the observed service order."""
    t0 = asyncio.create_task(hold(sched, "owner", None, order, 0.05))
    await asyncio.sleep(0.01)
    tasks = [asyncio.create_task(hold(sched, u, key, order))
             for u, key, _ in users]
    await asyncio.sleep(0.005)
    for u, _, pass_v in users:
        sched._passes[u] = pass_v
    await asyncio.gather(t0, *tasks)


async def test_affinity_prefers_resident():
    s = FairScheduler(sticky_extra_turns=0, affinity_extra_turns=2,
                      queue_timeout_s=5)
    s.note_slot(0, "convoA")
    order = []
    # bob has strictly the lowest pass, but alice's conversation is resident
    await queue_three(s, order, [("alice", "convoA", 100.0),
                                 ("bob", None, 0.0),
                                 ("carol", None, 50.0)])
    check("resident convo served before lower-pass users",
          order == ["owner", "alice", "bob", "carol"], order)


async def test_affinity_disabled():
    s = FairScheduler(sticky_extra_turns=0, affinity_extra_turns=0,
                      queue_timeout_s=5)
    s.note_slot(0, "convoA")
    order = []
    await queue_three(s, order, [("alice", "convoA", 100.0),
                                 ("bob", None, 0.0),
                                 ("carol", None, 50.0)])
    check("affinity_extra_turns=0 keeps strict pass order",
          order == ["owner", "bob", "carol", "alice"], order)


async def test_affinity_bound():
    s = FairScheduler(sticky_extra_turns=0, affinity_extra_turns=1,
                      queue_timeout_s=5)
    s.note_slot(0, "convoA")
    s.note_slot(1, "convoC")
    order = []
    # two resident conversations outrank bob by affinity, but the bound of 1
    # forces the strict pick (bob) after a single affinity override
    await queue_three(s, order, [("alice", "convoA", 100.0),
                                 ("bob", None, 0.0),
                                 ("carol", "convoC", 200.0)])
    check("affinity bounded so non-resident user is not starved",
          order == ["owner", "alice", "bob", "carol"], order)


def test_note_slot_dedupe():
    s = FairScheduler()
    s.note_slot(0, "convoA")
    s.note_slot(1, "convoA")  # conversation moved slots
    s.note_slot(2, "convoB")
    check("conversation lives in at most one slot",
          s._slot_convo == {1: "convoA", 2: "convoB"}, s._slot_convo)
    s.clear_slot_affinity()
    check("backend replacement clears slot affinity", not s._slot_convo,
          s._slot_convo)


class FakeConfig:
    def __init__(self, raw):
        self.raw = raw

    def get(self, *keys, default=None):
        value = self.raw
        for key in keys:
            if not isinstance(value, dict) or key not in value:
                return default
            value = value[key]
        return value


def test_capacity_config():
    default = _scheduler_from_config(FakeConfig({}))
    configured = _scheduler_from_config(
        FakeConfig({"scheduler": {"capacity": 4}}))
    check("scheduler config defaults capacity to one", default.capacity == 1,
          default.capacity)
    check("scheduler config accepts explicit capacity",
          configured.capacity == 4, configured.capacity)


def test_conversation_key_stability():
    opening = [
        {"role": "system", "content": "be concise"},
        {"role": "user", "content": [{"type": "text", "text": "hello"}]},
    ]
    grown = opening + [
        {"role": "assistant", "content": "hi"},
        {"role": "user", "content": "next question"},
    ]
    check("chat key remains stable as history grows",
          _convo_key({"messages": opening}) == _convo_key({"messages": grown}))

    anthropic_a = {"system": "be concise", "messages": opening[1:]}
    anthropic_b = {"system": "be concise", "messages": grown[1:]}
    check("top-level system and first user form stable key",
          _convo_key(anthropic_a) == _convo_key(anthropic_b))

    changed_user = [opening[0], {"role": "user", "content": "different"}]
    check("different opening user messages do not alias",
          _convo_key({"messages": opening}) !=
          _convo_key({"messages": changed_user}))

    response_a = {"conversation": "conv_123", "input": "new input"}
    response_b = {"conversation": {"id": "conv_123"},
                  "input": [{"role": "user", "content": "later"}]}
    check("Responses conversation identifier is preserved across inputs",
          _convo_key(response_a) == _convo_key(response_b))
    check("Responses parent identifier excludes concurrent branches",
          _convo_key({"previous_response_id": "resp_1", "input": "a"}) ==
          _convo_key({"previous_response_id": "resp_1", "input": "b"}))


class FakeRequest:
    def __init__(self, name, payload):
        self.name = name
        self.path = "/v1/chat/completions"
        self.path_qs = self.path
        self.method = "POST"
        self.headers = {}
        self._body = json.dumps(payload).encode()

    async def read(self):
        return self._body


async def test_handler_parallel_conversation_seam():
    gateway = Gateway.__new__(Gateway)
    gateway.owner = "owner"
    gateway.sched = FairScheduler(capacity=2, sticky_extra_turns=0,
                                  affinity_extra_turns=0, queue_timeout_s=5)
    gateway.model = type("Model", (), {
        "disabled": False,
        "disabled_until": None,
        "active": type("Active", (), {"state": "running"})(),
    })()
    gateway.power = type("Power", (), {"serving_allowed": True})()
    gateway.usage = type("Usage", (), {"record": lambda *a, **k: None})()

    started = {name: asyncio.Event() for name in ("a1", "b", "a2")}
    finish = {name: asyncio.Event() for name in started}
    keys = {}

    async def forward(request, body, login, arrived, wait_s, convo_key):
        keys[request.name] = convo_key
        started[request.name].set()
        await finish[request.name].wait()
        return request.name

    gateway._forward = forward
    old_identify = server_module.identify

    async def same_user(request, body_user):
        return "alice", "tailscale"

    server_module.identify = same_user
    opening_a = {"messages": [{"role": "system", "content": "s"},
                               {"role": "user", "content": "A"}]}
    grown_a = {"messages": opening_a["messages"] +
              [{"role": "assistant", "content": "answer"},
               {"role": "user", "content": "followup"}]}
    opening_b = {"messages": [{"role": "system", "content": "s"},
                               {"role": "user", "content": "B"}]}
    tasks = []
    try:
        tasks.append(asyncio.create_task(
            gateway.h_proxy(FakeRequest("a1", opening_a))))
        await asyncio.wait_for(started["a1"].wait(), 1)
        tasks.append(asyncio.create_task(
            gateway.h_proxy(FakeRequest("b", opening_b))))
        await asyncio.wait_for(started["b"].wait(), 1)
        tasks.append(asyncio.create_task(
            gateway.h_proxy(FakeRequest("a2", grown_a))))
        await asyncio.sleep(0)
        check("same user can fill capacity with different conversations",
              len(gateway.sched._active) == 2, gateway.sched.status())
        check("handler keeps the same conversation excluded",
              not started["a2"].is_set(), gateway.sched.status())

        finish["b"].set()
        await asyncio.wait_for(tasks[1], 1)
        await asyncio.sleep(0)
        check("free capacity does not bypass active conversation exclusion",
              not started["a2"].is_set(), gateway.sched.status())
        finish["a1"].set()
        await asyncio.wait_for(tasks[0], 1)
        await asyncio.wait_for(started["a2"].wait(), 1)
        check("growing-history request starts after prior lease releases",
              keys["a1"] == keys["a2"], keys)
        finish["a2"].set()
        await asyncio.wait_for(tasks[2], 1)
        check("handler releases every exact lease", not gateway.sched._active,
              gateway.sched.status())
    finally:
        server_module.identify = old_identify
        for event in finish.values():
            event.set()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_disable_lifecycle_clears_affinity():
    class AdminRequest:
        headers = {}
        remote = "127.0.0.1"
        can_read_body = False

    class Model:
        disabled = False

        async def disable(self, duration):
            self.disabled = True

        def info(self):
            return {"disabled": self.disabled}

    gateway = Gateway.__new__(Gateway)
    gateway.owner = "owner"
    gateway.model = Model()
    gateway.sched = FairScheduler()
    gateway.sched.note_slot(2, "stale-conversation")
    response = await gateway.h_off(AdminRequest())
    check("administrative disable succeeds", response.status == 200,
          response.status)
    check("administrative disable clears slot affinity",
          not gateway.sched._slot_convo, gateway.sched._slot_convo)


async def test_watchdog_disable_clears_affinity():
    class Model:
        managed = True
        swap_state = None
        active = type("Active", (), {"pid": 12345})()

        async def disable(self, duration):
            self.active.pid = None

    gateway = type("Gateway", (), {})()
    gateway.model = Model()
    gateway.sched = FairScheduler()
    gateway.sched.note_slot(1, "stale-watchdog-conversation")
    watchdog = Watchdog(gateway, model_footprint_mb=1,
                        gateway_rss_mb=999999)
    old_footprint = watchdog_module.footprint_mb
    old_rss = watchdog_module.rss_mb
    watchdog_module.footprint_mb = lambda pid: 2
    watchdog_module.rss_mb = lambda pid: 0
    try:
        await watchdog._check()
    finally:
        watchdog_module.footprint_mb = old_footprint
        watchdog_module.rss_mb = old_rss
    check("watchdog disable clears slot affinity",
          not gateway.sched._slot_convo, gateway.sched._slot_convo)


async def test_capacity_and_exact_leases():
    s = FairScheduler(capacity=3, sticky_extra_turns=0,
                      affinity_extra_turns=0, queue_timeout_s=5)
    leases = await asyncio.gather(
        s.acquire("alice", "a"),
        s.acquire("bob", "b"),
        s.acquire("carol", None),
    )
    check("capacity grants three opaque leases", len(s._active) == 3,
          s.status())

    fourth = asyncio.create_task(s.acquire("dave", "d"))
    await asyncio.sleep(0)
    check("capacity blocks the fourth ticket", not fourth.done(), s.status())
    s.release(leases[1])
    lease4 = await asyncio.wait_for(fourth, 1)
    check("releasing exact lease opens one slot",
          set(s.status()["active"]) == {"alice", "carol", "dave"},
          s.status())

    try:
        s.release(leases[1])
    except ValueError:
        double_rejected = True
    else:
        double_rejected = False
    check("double release is rejected", double_rejected)
    s.release(leases[0])
    s.release(leases[2])
    s.release(lease4)


async def test_same_conversation_is_serialized():
    s = FairScheduler(capacity=3, sticky_extra_turns=0,
                      affinity_extra_turns=0, queue_timeout_s=5)
    first = await s.acquire("alice", "shared")
    blocked = asyncio.create_task(s.acquire("bob", "shared"))
    independent = asyncio.create_task(s.acquire("carol", "other"))
    unrestricted = asyncio.create_task(s.acquire("dave", None))
    other, free = await asyncio.gather(independent, unrestricted)
    await asyncio.sleep(0)
    check("same non-null conversation cannot run concurrently",
          not blocked.done(), s.status())
    check("different and null conversations still fill capacity",
          len(s._active) == 3, s.status())
    s.release(first)
    second = await asyncio.wait_for(blocked, 1)
    check("blocked conversation runs after its exact lease releases",
          second in s._active, s.status())
    s.release(other)
    s.release(free)
    s.release(second)


async def test_legacy_release_and_ambiguity():
    serial = FairScheduler(queue_timeout_s=5)
    await serial.acquire("alice", "a")
    serial.release("alice")
    check("capacity-1 release(user) remains compatible",
          not serial._active, serial.status())

    parallel = FairScheduler(capacity=2, queue_timeout_s=5)
    a, b = await asyncio.gather(parallel.acquire("alice", "a"),
                                parallel.acquire("alice", "b"))
    try:
        parallel.release("alice")
    except ValueError:
        ambiguous_rejected = True
    else:
        ambiguous_rejected = False
    check("parallel same-user release requires exact lease", ambiguous_rejected)
    parallel.release(a)
    parallel.release(b)


async def test_exclusive_swap_drains_capacity():
    s = FairScheduler(capacity=2, sticky_extra_turns=0,
                      affinity_extra_turns=0, queue_timeout_s=5)
    a, b = await asyncio.gather(s.acquire("alice", "a"),
                                s.acquire("bob", "b"))
    swap_task = asyncio.create_task(s.acquire("__swap__"))
    queued = asyncio.create_task(s.acquire("carol", "c"))
    await asyncio.sleep(0)
    check("swap request starts draining and blocks new dispatch",
          s.status()["draining"] and not swap_task.done() and not queued.done(),
          s.status())
    s.release(a)
    await asyncio.sleep(0)
    check("exclusive waits for every active lease",
          not swap_task.done() and not queued.done(), s.status())
    s.release(b)
    swap = await asyncio.wait_for(swap_task, 1)
    check("swap owns scheduler exclusively",
          list(s._active) == [swap] and not queued.done(), s.status())
    s.release(swap)
    after = await asyncio.wait_for(queued, 1)
    check("normal dispatch resumes after swap", after in s._active, s.status())
    s.release(after)


def test_capacity_validation():
    try:
        FairScheduler(capacity=0)
    except ValueError:
        rejected = True
    else:
        rejected = False
    check("capacity must be positive", rejected)


async def test_capacity_fn_shrink_does_not_preempt():
    box = {"cap": 4}
    s = FairScheduler(capacity=4, sticky_extra_turns=0, affinity_extra_turns=0,
                      queue_timeout_s=5, capacity_fn=lambda: box["cap"])
    leases = await asyncio.gather(*(s.acquire(f"u{i}", str(i)) for i in range(4)))
    check("capacity_fn=4 grants all four leases", len(s._active) == 4, s.status())

    box["cap"] = 2
    check("shrinking capacity_fn does not preempt active leases",
          len(s._active) == 4, s.status())

    queued = asyncio.create_task(s.acquire("u4", "4"))
    await asyncio.sleep(0)
    check("shrunk capacity_fn blocks new grants beyond the dynamic value",
          not queued.done(), s.status())

    s.release(leases[0])
    s.release(leases[1])
    await asyncio.sleep(0)
    check("dispatch keeps honoring the shrunk value after releases",
          not queued.done() and len(s._active) == 2, s.status())

    for lease in leases[2:]:
        s.release(lease)
    queued.cancel()
    try:
        await queued
    except asyncio.CancelledError:
        pass


async def test_capacity_fn_grow_notifies_queued():
    box = {"cap": 1}
    s = FairScheduler(capacity=4, sticky_extra_turns=0, affinity_extra_turns=0,
                      queue_timeout_s=5, capacity_fn=lambda: box["cap"])
    first = await s.acquire("u0", "0")
    queued = asyncio.create_task(s.acquire("u1", "1"))
    await asyncio.sleep(0)
    check("dynamic cap of one blocks a second ticket", not queued.done(), s.status())

    box["cap"] = 3
    check("bumping capacity_fn alone does not dispatch without a trigger",
          not queued.done(), s.status())
    s.notify_capacity()
    granted = await asyncio.wait_for(queued, 1)
    check("notify_capacity dispatches queued tickets once capacity_fn rises",
          granted in s._active and len(s._active) == 2, s.status())
    s.release(first)
    s.release(granted)


def test_capacity_fn_clamped_to_one_and_to_static_ceiling():
    s = FairScheduler(capacity=3, capacity_fn=lambda: 0)
    check("capacity_fn<=0 still admits at least one lane",
          s._capacity_now() == 1, s._capacity_now())
    s.capacity_fn = lambda: -5
    check("negative capacity_fn clamps to one lane",
          s._capacity_now() == 1, s._capacity_now())
    s.capacity_fn = lambda: 10
    check("capacity_fn above the static capacity clamps down to it",
          s._capacity_now() == 3, s._capacity_now())
    s.capacity_fn = None
    check("no capacity_fn falls back to the static capacity",
          s._capacity_now() == 3, s._capacity_now())


def _fake_telemetry(sessions=4, lane_cap=4, batching=True,
                    footprint_bytes=200_000_000, slots=None):
    return {
        "object": "ds4.slots",
        "sessions": sessions,
        "ctx": 524288,
        "batching": batching,
        "lane_cap": lane_cap,
        "phys_footprint_bytes": footprint_bytes,
        "slots": slots if slots is not None else [
            {"id": i, "created": False, "reserved": False, "pos": 0,
             "ctx_size": 524288, "comp_alloc_bytes": 0,
             "comp_cap_bytes": 8_000_000_000, "last_used": 0}
            for i in range(sessions)
        ],
    }


def test_compute_allowed_generous_budget_fills_cap():
    t = _fake_telemetry()
    allowed, info = compute_allowed(t, budget_mb=100000, ceiling=4,
                                    slot_seed_mb=600, lane_reserve_min_mb=1024)
    check("fresh, shallow telemetry with generous budget admits the full cap",
          allowed == info["cap"] == 4, (allowed, info))


def test_compute_allowed_shrinks_as_slots_deepen():
    shallow = _fake_telemetry(footprint_bytes=200_000_000)
    deep_slots = [
        {"id": i, "created": True, "reserved": False, "pos": 400000,
         "ctx_size": 524288, "comp_alloc_bytes": 3_000_000_000,
         "comp_cap_bytes": 8_000_000_000, "last_used": 0}
        for i in range(4)
    ]
    deep = _fake_telemetry(footprint_bytes=12_000_000_000, slots=deep_slots)
    allowed_shallow, _ = compute_allowed(shallow, 20000, 4, 600, 1024)
    allowed_deep, _ = compute_allowed(deep, 20000, 4, 600, 1024)
    check("deepening conversations monotonically shrink allowed lanes",
          allowed_deep < allowed_shallow, (allowed_shallow, allowed_deep))


def test_compute_allowed_batching_false():
    t = _fake_telemetry(batching=False)
    allowed, _ = compute_allowed(t, budget_mb=100000, ceiling=4,
                                 slot_seed_mb=600, lane_reserve_min_mb=1024)
    check("batching false forces a single lane regardless of headroom",
          allowed == 1, allowed)


def test_compute_allowed_headroom_floor():
    t = _fake_telemetry(footprint_bytes=90_000 * 1024 * 1024)
    allowed, info = compute_allowed(t, budget_mb=1000, ceiling=4,
                                    slot_seed_mb=600, lane_reserve_min_mb=1024)
    check("headroom below one reserve floors at one lane, never zero",
          allowed == 1 and info["headroom_mb"] < 0, (allowed, info))


def test_compute_allowed_uncreated_slot_uses_seed():
    t = _fake_telemetry()
    allowed, info = compute_allowed(t, budget_mb=100000, ceiling=4,
                                    slot_seed_mb=9999, lane_reserve_min_mb=1)
    check("uncreated slots reserve slot_seed_mb",
          all(r == 9999 for r in info["reserves_mb"]), info["reserves_mb"])


def test_compute_allowed_unknown_footprint_is_serial():
    t = _fake_telemetry(footprint_bytes=0)
    allowed, info = compute_allowed(t, budget_mb=100000, ceiling=4,
                                    slot_seed_mb=600, lane_reserve_min_mb=1024)
    check("missing/zero footprint telemetry rounds down to one lane",
          allowed == 1 and info["footprint_mb"] is None, (allowed, info))


def test_compute_allowed_cap_is_minimum_of_three():
    t = _fake_telemetry(sessions=6, lane_cap=2)
    allowed, info = compute_allowed(t, budget_mb=100000, ceiling=4,
                                    slot_seed_mb=600, lane_reserve_min_mb=1024)
    check("cap is min(ceiling, lane_cap, sessions)",
          info["cap"] == 2 and allowed == 2, (allowed, info))


def main():
    asyncio.run(test_affinity_prefers_resident())
    asyncio.run(test_affinity_disabled())
    asyncio.run(test_affinity_bound())
    test_note_slot_dedupe()
    test_capacity_config()
    test_conversation_key_stability()
    asyncio.run(test_capacity_and_exact_leases())
    asyncio.run(test_same_conversation_is_serialized())
    asyncio.run(test_legacy_release_and_ambiguity())
    asyncio.run(test_exclusive_swap_drains_capacity())
    asyncio.run(test_handler_parallel_conversation_seam())
    asyncio.run(test_disable_lifecycle_clears_affinity())
    asyncio.run(test_watchdog_disable_clears_affinity())
    test_capacity_validation()
    asyncio.run(test_capacity_fn_shrink_does_not_preempt())
    asyncio.run(test_capacity_fn_grow_notifies_queued())
    test_capacity_fn_clamped_to_one_and_to_static_ceiling()
    test_compute_allowed_generous_budget_fills_cap()
    test_compute_allowed_shrinks_as_slots_deepen()
    test_compute_allowed_batching_false()
    test_compute_allowed_headroom_floor()
    test_compute_allowed_uncreated_slot_uses_seed()
    test_compute_allowed_unknown_footprint_is_serial()
    test_compute_allowed_cap_is_minimum_of_three()
    print(f"\n{PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
