# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""A master who reads FLAT right after his own fill may simply not have caught up.

Run:  cd backend && python tests/test_flat_read_race.py
No network, no Redis, no Supabase.

THE RACE. Whether a master's order OPENED a position or CLOSED one is decided
by reading his position. Right after one of his orders fills, that read is at
its least trustworthy: Delta reports the fill before its position endpoint
catches up.

    2026-11-30 00:31:56, P-BTC-58000-301126 — master opens a 3300 short
      .613  position reads 0 -> "master is now FLAT, this order closed it"
      .683  the position event arrives: size = -3300
      .959  "follower holds +0 — not reducible by a sell, skipping"
      :32:01 confirm-copy sweeps and puts on all 3296

Seventy milliseconds. JD algo3 took NONE of a 3300-lot position, and only got
it because the safety net ran five seconds later.

A single fresh re-read was already the defence, added after the same shape bit
on 2026-09-01 and 2026-09-02. It is not enough, because the lag is at the
exchange rather than in our cache: the fresh read returned 0 too.

BOTH WAYS OF BEING WRONG ARE EXPENSIVE, which is why this buys better evidence
rather than flipping the default:
  * an entry read as a close  -> the follower copies nothing
  * a close read as an entry  -> the follower holds what the master has left
    (2026-08-28, C-BTC-81000: 8 lots stranded for 6m30s)

So: keep asking while it reads flat, for up to half a second. The branch fired
6 times in 3077 mirror events on 2026-11-30 (0.2%), so the cost is confined to
the case that needs it.
"""
import asyncio
import inspect
import re
import sys
import time

from app.core import copy_engine as ce
from app.core.copy_engine import CopyEngine

FAILURES = []

SYM = "P-BTC-58000-301126"
MASTER = {"id": "m1", "name": "JD algo4", "is_master": True}


def check(name, got, want):
    ok = got == want
    print("  " + ("PASS" if ok else "FAIL") + "  " + name
          + ("" if ok else "  got %r, want %r" % (got, want)))
    if not ok:
        FAILURES.append(name)


def check_true(name, ok, got=None):
    print("  " + ("PASS" if ok else "FAIL") + "  " + name
          + ("" if ok else "  got %r" % (got,)))
    if not ok:
        FAILURES.append(name)


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def engine(reads):
    """A CopyEngine stubbed down to the one read this logic depends on.

    `reads` is the sequence the exchange returns for successive position
    reads — the real lag, replayed.
    """
    eng = object.__new__(CopyEngine)
    eng._reads = list(reads)
    eng.calls = []

    async def _signed(master_row, symbol, fresh=False):
        eng.calls.append(fresh)
        return eng._reads.pop(0) if eng._reads else eng._reads_last

    eng._reads_last = reads[-1] if reads else 0
    eng._master_position_signed = _signed
    # Keep the test quick; the production pause is 0.25s.
    eng._FLAT_RECHECK_PAUSE = 0.001
    return eng


# ---------------------------------------------------------------------------
def test_a_lagging_flat_read_is_not_taken_at_face_value():
    """The live case: flat, flat, then the truth."""
    print("\n1. a flat read that is only lag is caught")
    eng = engine([0, 0, -3300])
    got = run(eng._master_flat_or_lagging(MASTER, SYM))
    check("the master is short 3300, not flat", got, -3300)
    check_true("every read asked for fresh data", all(eng.calls), eng.calls)


def test_a_master_who_really_is_flat_still_reads_flat():
    """The other half. A genuine close must still be a close — getting this
    wrong strands the follower in a position the master has left."""
    print("\n2. a master who really is flat is believed")
    eng = engine([0, 0, 0])
    check("flat", run(eng._master_flat_or_lagging(MASTER, SYM)), 0)
    check("and it stopped asking after the limit", len(eng.calls),
          CopyEngine._FLAT_RECHECK_ATTEMPTS)


def test_a_master_still_holding_costs_nothing():
    """The 99.8% path: one read, no pause, no retry."""
    print("\n3. a master still holding is answered on the first read")
    eng = engine([3300])
    check("answered", run(eng._master_flat_or_lagging(MASTER, SYM)), 3300)
    check("exactly one read", len(eng.calls), 1)


def test_an_unreadable_position_is_not_retried_into_a_number():
    """None means 'could not tell'. It must stay None — never become 0, which
    the caller would read as 'the master is flat'."""
    print("\n4. an unreadable position stays unreadable")
    eng = engine([None])
    check("still None", run(eng._master_flat_or_lagging(MASTER, SYM)), None)
    check("and not retried", len(eng.calls), 1)


def test_the_delay_is_bounded():
    print("\n5. the wait is bounded")
    eng = engine([0, 0, 0])
    eng._FLAT_RECHECK_PAUSE = 0.05
    t0 = time.time()
    run(eng._master_flat_or_lagging(MASTER, SYM))
    waited = time.time() - t0
    check_true("under a quarter second with a 50ms pause", waited < 0.25, waited)
    budget = (CopyEngine._FLAT_RECHECK_ATTEMPTS - 1) * CopyEngine._FLAT_RECHECK_PAUSE
    check_true("production budget is at most 0.5s", budget <= 0.5, budget)


def test_the_inference_still_reads_a_real_close_as_a_close():
    """_infer_reduce_only itself is unchanged — this pins that."""
    print("\n6. the inference rules are untouched")
    f = CopyEngine._infer_reduce_only
    check_true("sell against a long reduces",
               bool(f("sell", 3300, master_order_filled=False)))
    check_true("buy against a short reduces",
               bool(f("buy", -3300, master_order_filled=False)))
    check_true("flat AND filled is still a close",
               bool(f("sell", 0, master_order_filled=True)))
    check("flat but NOT filled is not a close",
          f("sell", 0, master_order_filled=False), None)
    check("an unreadable position decides nothing",
          f("sell", None, master_order_filled=True), None)
    check("a sell alongside a short is not a reduction",
          f("sell", -3300, master_order_filled=False), None)


def test_the_mirror_path_actually_uses_it():
    """TESTING THE HELPER IS NOT TESTING THE FIX.

    Every check above stayed green when the call site in _mirror_place was
    reverted to the single fresh read — the helper was still correct, it just
    was not being called. That is the same mistake that let the paper bracket
    bug ship: thirteen passing scenarios, none of them touching the method the
    engine actually calls.

    So this reads the engine's own source. The ambiguous branch must go through
    the re-checking reader, and must not settle for one fresh read.
    """
    print("\n7. the mirror path really goes through it")
    src = re.sub(r"\s+", " ", inspect.getsource(CopyEngine._mirror_place))
    check("_mirror_place calls the re-checking reader",
          src.count("_master_flat_or_lagging("), 1)
    check("and takes no single fresh position read there",
          len(re.findall(r"_master_position_signed\([^)]*fresh=True", src)), 0)


def test_no_open_position_is_not_an_error():
    """Delta refusing a bracket because the leg is flat is not a failure, and
    must not raise a 'Mirror Failed' alert for a stop nobody needed."""
    print("\n8. 'no open position' is recognised as nothing-to-protect")
    body = '{"error":{"code":"no_open_position"},"success":false}'
    check_true("spotted in the response body",
               ce._nothing_to_protect(RuntimeError("400"), body))
    check_true("spotted in the exception text",
               ce._nothing_to_protect(RuntimeError("no_open_position"), ""))
    check_true("a real rejection is still an error",
               not ce._nothing_to_protect(
                   RuntimeError("400"),
                   '{"error":{"code":"insufficient_margin"},"success":false}'))
    check_true("and an empty body is still an error",
               not ce._nothing_to_protect(RuntimeError("timeout"), ""))


if __name__ == "__main__":
    for t in (test_a_lagging_flat_read_is_not_taken_at_face_value,
              test_a_master_who_really_is_flat_still_reads_flat,
              test_a_master_still_holding_costs_nothing,
              test_an_unreadable_position_is_not_retried_into_a_number,
              test_the_delay_is_bounded,
              test_the_inference_still_reads_a_real_close_as_a_close,
              test_the_mirror_path_actually_uses_it,
              test_no_open_position_is_not_an_error):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
