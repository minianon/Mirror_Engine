# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""A deliberate hold is ONE message, and it says what it is waiting for.

Run:  cd backend && python tests/test_holding_alert.py
No network, no Redis, no Supabase.

WHAT WAS WRONG. The hold alert re-sent every STUCK_ALERT_WINDOW (30 minutes)
for as long as the hold lasted, because its throttle was never released and a
longer window would have silenced the NEXT genuine episode for a week. On
2026-12-01 JD algo3 sat held on C-BTC-62800-011226 for over an hour and the
desk got a reminder every half hour. That reads like a loop, and it spends the
attention the channel needs for things that are actually wrong.

Every other alert here is once per episode and re-arms when the problem clears.
This one now is too: the reconciler's "anything that settled stops being
tracked" sweep releases the throttle, so one hold is one message and a later
hold on the same leg speaks again.

AND IT SAYS WHY. The message told you the engine was waiting and never what
for. The usual answer is the one fact that decides whether a human steps in:

    master   3300 @ 2.2  ->  2049 filled
    follower 3293 @ 2.2  ->     0 filled

Same price, same side, his order placed first. The follower carried 2.6x the
master's exposure for seventy-four minutes and nothing said so.

"waiting 4440s" is also not a duration anybody reads, and "no action needed" is
true of a gap that settles in seconds and a lie about one that has run an hour.
"""
import asyncio
import inspect
import sys

import app.services.telegram_client as tg
from app.core.copy_engine import CopyEngine

FAILURES = []

SENT = []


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
    """SET NX EX, which is all _should_send uses."""
    def __init__(self):
        self.keys = {}

    async def set(self, k, v, nx=False, ex=None):
        if nx and k in self.keys:
            return None
        self.keys[k] = v
        return True

    async def delete(self, k):
        self.keys.pop(k, None)


def setup():
    SENT.clear()
    tg._redis = Redis()
    tg._r = lambda: tg._redis

    async def fake_send(text, account=None, account_id=None):
        SENT.append(text)
        return True

    tg.send_message = fake_send
    tg.telegram_enabled = lambda: True
    return tg._redis


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def hold(seconds=60, detail=""):
    return run(tg.notify_holding("JD algo3", "C-BTC-62800-011226", 3293, 1250,
                                 master=-1251, seconds=seconds, detail=detail))


# ---------------------------------------------------------------------------
def test_one_hold_is_one_message():
    print("\n1. a hold that lasts does NOT keep speaking")
    setup()
    for _ in range(6):
        hold(seconds=3600)
    check("six detections, one message", len(SENT), 1)


def test_a_later_hold_speaks_again():
    """Once-per-episode, not once-per-week. Releasing the throttle is what
    makes the difference, and the reconciler does it when the leg settles."""
    print("\n2. a NEW hold on the same leg is not swallowed")
    r = setup()
    hold()
    check("first", len(SENT), 1)
    run(tg.clear_alert("holding:JD algo3:C-BTC-62800-011226"))
    hold()
    check("after the episode ended, it speaks again", len(SENT), 2)


def test_the_window_is_once_per_episode():
    print("\n3. the throttle is the once-per-episode one")
    # The CALL, not the whole source — the old window is named in a comment
    # explaining why it changed, and that comment is worth keeping.
    src = inspect.getsource(tg.notify_holding)
    call = next(l for l in src.splitlines() if "_should_send(" in l)
    check_true("the throttle is once-per-episode", "ONCE_WINDOW" in call, call.strip())
    check_true("not the 30-minute stuck window",
               "STUCK_ALERT_WINDOW" not in call, call.strip())


def test_the_reconciler_releases_it():
    """Without this the long window would silence the leg for a week."""
    print("\n4. the reconciler clears it when the episode ends")
    src = inspect.getsource(CopyEngine._reconcile_positions)
    check_true("a hold episode clears its throttle",
               'clear_alert(f"holding:' in src, src.count("clear_alert"))
    check_true("and only a hold takes that path", '_sk[1] == "hold"' in src)


def test_it_says_what_it_is_waiting_for():
    print("\n5. the message carries the reason when there is one")
    setup()
    hold(detail="its own exit: 0 of 3293 filled @ 2.2 · the master's: 2049 of 3300")
    check_true("the detail is in the message", "0 of 3293 filled" in SENT[0], SENT[0])
    check_true("and so is the master's progress", "2049 of 3300" in SENT[0])


def test_durations_are_readable():
    print("\n6. seconds are not a duration past a minute or two")
    check("5s", tg._duration(5), "5s")
    check("95s", tg._duration(95), "1m 35s")
    check("600s", tg._duration(600), "10m")
    check("4440s — the live case", tg._duration(4440), "1h 14m")
    check("7200s", tg._duration(7200), "2h")


def test_no_action_needed_is_not_claimed_forever():
    print("\n7. a long hold stops saying 'no action needed'")
    setup()
    hold(seconds=30)
    check_true("a short hold needs nothing", "no action needed" in SENT[0], SENT[0])
    setup()
    hold(seconds=4440)
    check_true("an hour-long one says to look",
               "worth a look" in SENT[0] and "no action needed" not in SENT[0], SENT[0])
    check_true("and shows the readable duration", "1h 14m" in SENT[0], SENT[0])


def test_it_still_reads_as_deliberate():
    """It must never read like a failure — that sends someone hunting a bug
    that does not exist."""
    print("\n8. it still reads as a decision, not a fault")
    setup()
    hold(seconds=4440)
    t = SENT[0]
    check_true("framed as deliberate", "Holding on purpose" in t)
    check_true("explains the reasoning", "would fill at a different price" in t)
    check_true("never says failed", "Failed" not in t and "Mismatch" not in t)


def test_a_missing_reason_does_not_block_the_alert():
    print("\n9. no reason available still sends the alert")
    setup()
    hold(detail="")
    check("sent anyway", len(SENT), 1)
    check_true("just without the extra line", "queued behind" not in SENT[0])


if __name__ == "__main__":
    for t in (test_one_hold_is_one_message,
              test_a_later_hold_speaks_again,
              test_the_window_is_once_per_episode,
              test_the_reconciler_releases_it,
              test_it_says_what_it_is_waiting_for,
              test_durations_are_readable,
              test_no_action_needed_is_not_claimed_forever,
              test_it_still_reads_as_deliberate,
              test_a_missing_reason_does_not_block_the_alert):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
