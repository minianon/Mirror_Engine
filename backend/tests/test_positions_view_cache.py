# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""The dashboard must not out-shout the copy engine on its own event loop.

Run:  cd backend && python tests/test_positions_view_cache.py
No network, no Redis, no Supabase.

WHAT WAS MEASURED, 2026-11-30, twenty hours of production:

    1,433,712  outbound HTTP calls in total
      677,940  of them to /v2/positions/margined   (47%, 9.4 per second)
       72,782  GET /api/positions from the dashboard
       71,744  GET /api/accounts

/api/positions reads the exchange for EVERY account on EVERY request, so the
dashboard polling once a second against nine accounts produces almost exactly
the 678k figure. Each read also built a fresh HTTPS client and tore it down,
making most of them TLS handshakes.

The cost landed on the copy engine, which shares this event loop. In those
bursts Delta's own websocket events arrived 1-2 seconds stale —

    [WSLAG] orders event 2.06s stale at processing

— and order mirrors that normally start in 0.03s started 10-12s late. Nothing
was mis-copied; the engine was simply queueing behind the dashboard.

So one read per account per tick, shared: a 2s cache plus single-flight, which
is below the 4s background poller, so the view is no less current than the
data behind it.

WHAT THIS MUST NOT TOUCH. Anything that decides a trade. The copy engine holds
its own clients and its own freshness rules; the background sync uses
_sync_accounts. Neither comes through here, and the last check below reads the
source to keep it that way.
"""
import asyncio
import inspect
import sys
import time

from app.api import positions as P

FAILURES = []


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


ACC = {"id": "acc-1", "name": "JD algo3", "environment": "live",
       "api_key": "k", "api_secret": "s"}
ACC2 = {"id": "acc-2", "name": "Dhwani1", "environment": "live",
        "api_key": "k", "api_secret": "s"}

POS = [{"product_symbol": "P-BTC-58000-301126", "size": -3295,
        "entry_price": "0.4", "unrealized_pnl": "0"}]


class Client:
    reads = 0
    closed = 0
    delay = 0.0
    boom = False

    def __init__(self, *_a, **_k):
        pass

    async def get_positions(self, *_a, **_k):
        Client.reads += 1
        if Client.delay:
            await asyncio.sleep(Client.delay)
        if Client.boom:
            raise RuntimeError("delta unreachable")
        return [dict(p) for p in POS]

    async def close(self):
        Client.closed += 1


def reset(delay=0.0, boom=False):
    P._pos_cache.clear()
    P._pos_inflight.clear()
    Client.reads = Client.closed = 0
    Client.delay, Client.boom = delay, boom
    P.client_for = lambda acc, db=None: Client()


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
def test_a_second_viewer_inside_the_window_costs_nothing():
    print("\n1. a repeat request inside the window makes no exchange call")
    reset()
    a = run(P._fetch_account_positions(ACC))
    b = run(P._fetch_account_positions(ACC))
    check("one exchange read for two requests", Client.reads, 1)
    check("and both got the same answer", a, b)
    check_true("which is a real position", len(a) == 1 and a[0]["symbol"].startswith("P-BTC"), a)


def test_simultaneous_viewers_share_one_read():
    """Single-flight. The dashboard polls ~1/s and every open tab and viewer
    multiplies it; without this each one starts its own read."""
    print("\n2. ten simultaneous requests make ONE exchange call")
    reset(delay=0.05)

    async def go():
        return await asyncio.gather(*[P._fetch_account_positions(ACC) for _ in range(10)])

    out = run(go())
    check("one read", Client.reads, 1)
    check("all ten answered", len(out), 10)
    check_true("identically", all(o == out[0] for o in out))


def test_the_window_does_expire():
    print("\n3. the cache is short, not sticky")
    reset()
    run(P._fetch_account_positions(ACC))
    check("first read", Client.reads, 1)
    P._pos_cache["acc-1"] = (P._pos_cache["acc-1"][0], time.time() - (P._POS_TTL + 0.1))
    run(P._fetch_account_positions(ACC))
    check("re-read once stale", Client.reads, 2)
    check_true("and the window is at most 2s", P._POS_TTL <= 2.0, P._POS_TTL)


def test_accounts_do_not_share_an_entry():
    print("\n4. one account's book is never served for another")
    reset()
    run(P._fetch_account_positions(ACC))
    run(P._fetch_account_positions(ACC2))
    check("a read each", Client.reads, 2)
    check_true("cached separately", set(P._pos_cache) == {"acc-1", "acc-2"}, set(P._pos_cache))


def test_a_failed_read_is_empty_and_not_cached():
    """An unreadable book must not be remembered as 'no positions' — the next
    viewer has to try again, and must not be told the account is flat."""
    print("\n5. a failed read returns empty and is not cached")
    reset(boom=True)
    check("empty", run(P._fetch_account_positions(ACC)), [])
    check_true("nothing cached", "acc-1" not in P._pos_cache, P._pos_cache)
    Client.boom = False
    run(P._fetch_account_positions(ACC))
    check("the next request really retries", Client.reads, 2)


def test_every_client_is_closed():
    """One client per read, and the read count is now the handshake count."""
    print("\n6. no client is leaked")
    reset()
    run(P._fetch_account_positions(ACC))
    run(P._fetch_account_positions(ACC))
    check("opened once", Client.reads, 1)
    check("closed once", Client.closed, 1)


def test_nothing_that_decides_a_trade_reads_through_here():
    """The whole safety argument. A cached position is fine for a VIEW and
    unacceptable for a sizing decision."""
    print("\n7. the cache is confined to the view")
    src = inspect.getsource(P)
    callers = [ln.strip() for ln in src.splitlines()
               if "_fetch_account_positions(" in ln and "async def" not in ln]
    check_true("only the list endpoint calls it here", len(callers) <= 2, callers)

    sync_src = inspect.getsource(P._sync_accounts)
    check_true("the background sync does NOT go through the cache",
               "_fetch_account_positions" not in sync_src)

    from app.core import copy_engine as ce
    check_true("and neither does the copy engine",
               "_fetch_account_positions" not in inspect.getsource(ce))


if __name__ == "__main__":
    for t in (test_a_second_viewer_inside_the_window_costs_nothing,
              test_simultaneous_viewers_share_one_read,
              test_the_window_does_expire,
              test_accounts_do_not_share_an_entry,
              test_a_failed_read_is_empty_and_not_cached,
              test_every_client_is_closed,
              test_nothing_that_decides_a_trade_reads_through_here):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
