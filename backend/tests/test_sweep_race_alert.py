# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""The 30s sweep must not call a live mirror "failed" while it is still in flight.

Run:  cd backend && python tests/test_sweep_race_alert.py
No network, no Redis, no Supabase.

WHAT HAPPENED. The sweep re-mirrors resting orders the follower does not have,
and says so — "RESTING ORDER MISSING ON THE FOLLOWER ... the live copy never
reached the exchange". That alert is meant to tell the desk the live path is
broken, so it has to be true.

    2026-12-01 00:29:50.677   master places his resting exit   (live event)
    2026-12-01 00:29:50.766   the sweep runs — 89ms later
    2026-12-01 00:29:52.228   the copy is placed, once, correctly

JD algo3 got the alert. Nothing had failed: at the instant the sweep looked,
the live mirror was 89 milliseconds old and still being processed. The leg
ended perfectly matched — master -3300 resting 3300 @ 2.2, follower -3294
resting 3294 @ 2.2 — and the leg lock had already made a duplicate impossible.

Four of these went out in the week to 2026-12-01 (JD algo3 twice, Dee1, Dee2).
Four false alarms a week on the one alert that means "the live path is broken"
is how an alert channel stops being read.

THE FIX, and its cost, stated plainly. The master order's age now travels with
the event, and the alarm is held when the order is younger than
RECONCILE_ALERT_MIN_AGE_SEC. THE GAP IS STILL FILLED IMMEDIATELY — only the
alarm waits, and the placement is logged either way. The cost: a live copy that
genuinely fails and is repaired by the sweep inside ten seconds now appears in
the log rather than on the phone. Beyond ten seconds it still alerts, and now
says how long it waited.
"""
import sys
from datetime import datetime, timedelta, timezone

from app.core import copy_engine as ce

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


def ev(age_sec=None, *, raw=None, source="reconcile"):
    e = {"source": source}
    if raw is not None:
        e["master_order_created_at"] = raw
    elif age_sec is not None:
        e["master_order_created_at"] = (
            datetime.now(timezone.utc) - timedelta(seconds=age_sec)).isoformat()
    return e


def alerts(event) -> bool:
    """The engine's own condition, kept in one place so the test cannot drift
    from it: alert unless the order is known to be younger than the window."""
    age = ce._master_order_age(event)
    return not (age is not None and age < ce.RECONCILE_ALERT_MIN_AGE_SEC)


# ---------------------------------------------------------------------------
def test_the_live_case():
    print("\n1. the 89ms race that produced the false alarm")
    age = ce._master_order_age(ev(0.089))
    check_true("age read as well under a second", age is not None and age < 1.0, age)
    check("no alert", alerts(ev(0.089)), False)


def test_a_genuinely_missing_order_still_alerts():
    """The whole point of the alert. An order the live path has had plenty of
    time for, and still has not mirrored, is a real failure."""
    print("\n2. an order the live path has had time for still alerts")
    check("alerts at 30s", alerts(ev(30)), True)
    check("alerts at 11s", alerts(ev(11)), True)
    check("and at 5 minutes", alerts(ev(300)), True)


def test_the_boundary():
    print("\n3. the boundary is where the constant says")
    check("just under the window: quiet", alerts(ev(9.5)), False)
    check("just over: speaks", alerts(ev(10.5)), True)
    check_true("and the window is 10s unless overridden",
               ce.RECONCILE_ALERT_MIN_AGE_SEC == 10.0, ce.RECONCILE_ALERT_MIN_AGE_SEC)


def test_an_unknown_age_alerts():
    """Silence has to be earned. A missing or unparseable timestamp is not
    evidence that anything is fine, so it behaves exactly as before the fix."""
    print("\n4. an unknown age is NOT treated as safe")
    check("no field at all", alerts(ev()), True)
    check("empty string", alerts(ev(raw="")), True)
    check("nonsense", alerts(ev(raw="not-a-date")), True)
    check("None", alerts(ev(raw=None)), True)


def test_delta_sends_two_timestamp_shapes():
    """Delta returns ISO strings from some endpoints and microseconds from
    others; the sweep reads whichever the open-orders listing gives."""
    print("\n5. both of Delta's timestamp formats are understood")
    now = datetime.now(timezone.utc)
    iso = ce._master_order_age({"master_order_created_at": (now - timedelta(seconds=2)).isoformat()})
    check_true("ISO string", iso is not None and 1.0 < iso < 4.0, iso)
    micros = int((now - timedelta(seconds=2)).timestamp() * 1_000_000)
    us = ce._master_order_age({"master_order_created_at": micros})
    check_true("microseconds since epoch", us is not None and 1.0 < us < 4.0, us)


def test_a_clock_skewed_future_timestamp_is_not_negative():
    print("\n6. a timestamp from the future reads as 0, not negative")
    future = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
    check("clamped", ce._master_order_age({"master_order_created_at": future}), 0.0)
    check("and a 0-age order does not alert", alerts(ev(raw=future)), False)


def test_the_live_path_is_untouched():
    """Only the SWEEP's placements go near this. A live mirror never does, and
    the order is already placed before the question is even asked."""
    print("\n7. nothing here applies to a live mirror")
    inspect = __import__("inspect")
    # _mirror_place split on 2026-12-01; the per-follower work, and so the
    # reconcile branch, now lives in _mirror_place_one.
    place = inspect.getsource(ce.CopyEngine._mirror_place_one)
    announce = inspect.getsource(ce.CopyEngine._announce_sweep_fill)

    check("the age gate lives in the announcer, not the mirror path",
          place.count("RECONCILE_ALERT_MIN_AGE_SEC"), 0)
    check("and the announcer has it", announce.count("RECONCILE_ALERT_MIN_AGE_SEC"), 1)
    check_true("which is only reached from the reconcile branch",
               '_announce_sweep_fill(' in place
               and place.index('source") == "reconcile"') < place.index("_announce_sweep_fill("))
    check_true("the order is already placed by then",
               place.index("Mirrored order") < place.index("_announce_sweep_fill("))
    check_true("and no alert is sent without passing the gate",
               announce.index("RECONCILE_ALERT_MIN_AGE_SEC") < announce.index("notify_mismatch"))


if __name__ == "__main__":
    for t in (test_the_live_case,
              test_a_genuinely_missing_order_still_alerts,
              test_the_boundary,
              test_an_unknown_age_alerts,
              test_delta_sends_two_timestamp_shapes,
              test_a_clock_skewed_future_timestamp_is_not_negative,
              test_the_live_path_is_untouched):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
