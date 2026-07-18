"""Unit tests for FairScheduler slot affinity (no HTTP, no model).

Run:  uv run python tests/test_scheduler.py
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ds4gateway.scheduler import FairScheduler  # noqa: E402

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
    await sched.acquire(user, key)
    order.append(user)
    await asyncio.sleep(hold_s)
    sched.release(user)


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


def main():
    asyncio.run(test_affinity_prefers_resident())
    asyncio.run(test_affinity_disabled())
    asyncio.run(test_affinity_bound())
    test_note_slot_dedupe()
    print(f"\n{PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
