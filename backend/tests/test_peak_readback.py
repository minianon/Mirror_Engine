# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""What bump_peak writes, get_peak must be able to read back.

Run:  cd backend && python tests/test_peak_readback.py
No network, no Redis — the redis handle is a dict.

WHY. The master's high-water size on a symbol tells the reconciler and the
position monitor "he is UNWINDING this leg, so a follower below target is our
own deliberate choice, not a fault". bump_peak writes it; get_peak reads it.

get_peak had never worked. Its parameter was named `owner_id` while its body
read `scope_id`, so every call raised NameError into a bare `except Exception`
and returned 0.0 — indistinguishable from "no peak recorded". Its one caller
then alerted on exactly the state the carve-out exists to excuse, filing
position-mismatch records for the engine's own correct decisions. (That alert
type is silent, so none of it reached Telegram; it was database and in-app
noise.) Found 2026-11-30.

The existing peak tests in test_order_ledger.py call bump_peak nine times and
get_peak never, which is how a function that always returned 0.0 sat there
unnoticed. A writer tested without its reader is half a test.
"""
import asyncio
import inspect
import re
import sys

from app.core import order_ledger as ledger

FAILURES = []

SYM = "P-BTC-76800-260826"
MASTER_ID = "fe7932f1-c62f-482b-883b-b546c43c99ac"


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


class Redis:
    """Just enough redis, and it RAISES on anything unexpected rather than
    swallowing — the bug being pinned was a silent exception."""
    def __init__(self):
        self.store = {}

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None):
        self.store[k] = v

    async def expire(self, k, ex):
        return True

    async def delete(self, k):
        self.store.pop(k, None)


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
def test_a_written_peak_can_be_read_back():
    """The whole bug, in one assertion."""
    print("\n1. what bump_peak writes, get_peak reads")
    r = Redis()
    run(ledger.bump_peak(r, MASTER_ID, SYM, 700))
    check("read back", run(ledger.get_peak(r, MASTER_ID, SYM)), 700.0)


def test_it_does_not_quietly_swallow_its_own_mistakes():
    """get_peak returned 0.0 for SEVEN MONTHS because a NameError looked
    exactly like 'no peak recorded'. Nothing could tell the two apart, so
    check the live read against the key bump_peak actually wrote."""
    print("\n2. zero means no peak, not a crashed read")
    r = Redis()
    check("unknown symbol is 0", run(ledger.get_peak(r, MASTER_ID, SYM)), 0.0)
    run(ledger.bump_peak(r, MASTER_ID, SYM, 700))
    written = [k for k in r.store]
    check("bump_peak wrote exactly one key", len(written), 1)
    check_true("and get_peak reads that same key",
               run(ledger.get_peak(r, MASTER_ID, SYM)) == 700.0, written)


def test_the_peak_is_a_running_maximum():
    print("\n3. it is a high-water mark, not the latest size")
    r = Redis()
    run(ledger.bump_peak(r, MASTER_ID, SYM, 700))
    run(ledger.bump_peak(r, MASTER_ID, SYM, 350))      # unwinding
    check("still the high", run(ledger.get_peak(r, MASTER_ID, SYM)), 700.0)
    run(ledger.bump_peak(r, MASTER_ID, SYM, 900))      # grew past it
    check("raised by a bigger position", run(ledger.get_peak(r, MASTER_ID, SYM)), 900.0)
    check_true("reading does not move the mark",
               run(ledger.get_peak(r, MASTER_ID, SYM)) == 900.0)


def test_it_is_scoped_to_the_master_not_the_owner():
    """One login may run several masters. Keyed on the owner, two of them
    trading the same contract shared a high-water mark — which is why the
    scope changed, and why the caller must pass the MASTER's account id."""
    print("\n4. two masters on one contract do not share a peak")
    r = Redis()
    run(ledger.bump_peak(r, "master-A", SYM, 700))
    run(ledger.bump_peak(r, "master-B", SYM, 120))
    check("A keeps its own", run(ledger.get_peak(r, "master-A", SYM)), 700.0)
    check("B keeps its own", run(ledger.get_peak(r, "master-B", SYM)), 120.0)
    check("and an unknown scope has none", run(ledger.get_peak(r, "owner-1", SYM)), 0.0)


def test_clearing_resets_it():
    print("\n5. a closed leg starts the next position clean")
    r = Redis()
    run(ledger.bump_peak(r, MASTER_ID, SYM, 700))
    run(ledger.clear_peak(r, MASTER_ID, SYM))
    check("cleared", run(ledger.get_peak(r, MASTER_ID, SYM)), 0.0)


def test_no_redis_is_survivable():
    print("\n6. a missing redis answers 0, not an exception")
    check("no handle", run(ledger.get_peak(None, MASTER_ID, SYM)), 0.0)
    check("no symbol", run(ledger.get_peak(Redis(), MASTER_ID, None)), 0.0)


def test_the_monitor_passes_the_master_id():
    """The caller half of the same bug: even with the NameError fixed, passing
    the follower's owner_id looks up a key nobody writes."""
    print("\n7. the position monitor reads it under the master's id")
    import inspect
    from app.core import position_monitor as pm
    src = re.sub(r"\s+", " ", inspect.getsource(pm.PositionMonitor.check_sync_and_alert))
    check_true("passes master_id", "get_peak(self.redis, master_id, symbol)" in src, src.count("get_peak"))
    check_true("and no longer the owner id", "get_peak(self.redis, follower_account" not in src)


if __name__ == "__main__":
    for t in (test_a_written_peak_can_be_read_back,
              test_it_does_not_quietly_swallow_its_own_mistakes,
              test_the_peak_is_a_running_maximum,
              test_it_is_scoped_to_the_master_not_the_owner,
              test_clearing_resets_it,
              test_no_redis_is_survivable,
              test_the_monitor_passes_the_master_id):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
