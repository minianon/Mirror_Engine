# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""The engine must not force-close a leg it has just decided to leave alone.

Run:  cd backend && python tests/test_handsoff_force_close.py
No network, no Redis, no Supabase.

2026-12-01 02:15, C-BTC-61400-011226. The master's stop fired on an option with
an almost empty book, and the engine said both of these, five seconds apart:

    02:15:40  hands-off: marked for 2 follower(s) — master SL/TP triggered;
              their own stops will close these legs
    02:15:45  Master exited C-BTC-61400-011226 MANUALLY — closing their legs now

Dhwani1's own stop had already filled 2997 @ 38. The redundant close then
failed and raised "Liquidity Unavailable" and "Mirror Failed" for a leg that
had closed itself exactly as designed. Dhwani2 was market-closed at 86%
slippage into an empty book — the real cost of the contradiction.

WHY THE CLASSIFIER CANNOT SEE IT. _classify_master_exit reads the most recent
filled order for a stop_order_type. When a stop triggers, Delta CANCELS the
stop order and fills through a new plain one:

    1730799612  buy 3000  filled 3000  stop_order_type=None            <- closed him
    1730659403  buy 3000  filled 0     stop_loss_order, cancelled      <- his stop

So a triggered stop is indistinguishable from a manual close in that history.
It answered "manual" 24 times out of 24 in the retained logs; the "sl_tp"
branch — the one the whole jittered-stop ladder is built around — had never
once run.

Hands-off is set from `master_stop_filled` with reason == "stop_trigger":
positive evidence off the websocket, not an inference from history. When the
two disagree, the evidence wins.

The second half of the fix is in order_executor: a CLOSE that fills nothing
because the position is already gone is a no-op, not a liquidity failure.
"""
import inspect
import sys

from app.core.copy_engine import CopyEngine
from app.core import order_executor as oe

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


def force_close_block() -> str:
    """The manual-exit force-close, as source."""
    src = inspect.getsource(CopyEngine._mirror_cancel)
    i = src.index("MANUALLY — followers")
    j = src.index("# else: master still holds it", i)
    return src[i:j]


# ---------------------------------------------------------------------------
def test_the_force_close_asks_about_hands_off():
    print("\n1. the force-close checks hands-off per follower")
    blk = force_close_block()
    check_true("it asks", "is_hands_off(" in blk, blk[-300:])
    check_true("per follower, not once for the symbol",
               "_f.get(\"id\")" in blk or "_f.get('id')" in blk)
    check_true("and skips rather than closing",
               blk.index("is_hands_off(") < blk.index("_close_follower_position("))


def test_it_still_closes_a_genuine_orphan():
    """The branch exists for a real case: the master closed by hand, so the
    follower's jittered stop sits far from price and will never fire. That
    close must still happen."""
    print("\n2. a leg that is NOT hands-off is still closed")
    blk = force_close_block()
    check_true("the close is still there", "_close_follower_position(" in blk)
    check_true("it is reached when the hands-off check does not continue",
               blk.count("continue") >= 1 and "await self._close_follower_position" in blk)


def test_the_classifier_is_no_longer_the_only_say():
    """_classify_master_exit answered 'manual' 24/24 in production because a
    triggered stop leaves no stop_order_type on the filled order. The engine
    must not act on that alone when it has seen the trigger itself."""
    print("\n3. the classifier is not the only evidence any more")
    src = inspect.getsource(CopyEngine._mirror_cancel)
    check_true("classification still runs", "_classify_master_exit(" in src)
    check_true("but hands-off is consulted after it",
               src.index("_classify_master_exit(") < src.index("is_hands_off("))


def test_an_exit_with_nothing_left_is_not_a_liquidity_failure():
    print("\n4. a close with nothing left to close is a no-op, not a failure")
    src = inspect.getsource(oe.OrderExecutor.execute) if hasattr(oe, "OrderExecutor") \
        else inspect.getsource(oe)
    i = src.index("nothing left to close")
    j = src.index("Not filled: no liquidity")
    check_true("the already-flat case is handled FIRST", i < j, (i, j))
    check_true("it is gated on an exit", "if is_exit:" in src[max(0, i - 900):i])
    check_true("it reads the real position", "get_positions()" in src[max(0, i - 900):i])
    check_true("records it as skipped, not failed", '"status": "skipped"' in src[i:j])
    check_true("and raises no alert",
               "liquidity_unavailable" not in src[i:j])


def test_an_unreadable_book_still_reports():
    """Never let the new check turn a real failure into silence."""
    print("\n5. if the position cannot be read, it still reports")
    src = inspect.getsource(oe)
    i = src.index("nothing left to close")
    j = src.index("Not filled: no liquidity")
    seg = src[i:j]
    check_true("the read is wrapped", "except Exception" in seg)
    check_true("and falls through to the old report",
               "reporting it" in seg or "fall through" in seg.lower())


def test_entries_are_untouched():
    """An ENTRY that fills nothing is still a liquidity failure — there is no
    position to check, and the follower genuinely did not get in."""
    print("\n6. an entry that fills nothing is still reported")
    src = inspect.getsource(oe)
    i = src.index("nothing left to close")
    guard = src[max(0, i - 900):i]
    check_true("the new path is exit-only", "if is_exit:" in guard)
    check_true("the old message still names both",
               "'close' if is_exit else 'entry'" in src[src.index("Not filled: no liquidity"):][:300])


if __name__ == "__main__":
    for t in (test_the_force_close_asks_about_hands_off,
              test_it_still_closes_a_genuine_orphan,
              test_the_classifier_is_no_longer_the_only_say,
              test_an_exit_with_nothing_left_is_not_a_liquidity_failure,
              test_an_unreadable_book_still_reports,
              test_entries_are_untouched):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
