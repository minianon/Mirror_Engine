# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""Realised P&L runs expiry to expiry, and says what it made before fees.

Run:  cd backend && python tests/test_pnl_cycle.py
No network, no Redis, no Supabase.

TWO CHANGES, both asked for by the desk on 2026-12-01 (Prathav).

1. THE WINDOW. Realised P&L was summed from IST midnight. Delta India's daily
   BTC options all expire at 12:00 UTC (17:30 IST) and the desk trades in that
   rhythm, so an IST calendar day cuts straight through the middle of a cycle:
   the evening's trades land in one date's figure and the next morning's closes
   of those same trades in another. It now runs from the last 12:00 UTC.

   On the day it shipped the two windows happened to agree — nothing had traded
   between 12:00 and 18:30 UTC — which is exactly why this is pinned rather
   than eyeballed.

2. GROSS BESIDE NET. realized_pnl_today is net: commission is negative and is
   already inside it. On 2026-12-01 JD algo4 had booked +213.06 of cashflow and
   paid -41.20 in commission across 34 closes, and the screen showed +171.86
   with nothing saying a fifth of the gains had gone in fees. The same ledger
   pass now also returns the `cashflow` half, so the difference between the two
   IS the cost of trading — no second call, and no subtracting two readings
   taken at different moments.
"""
import asyncio
import sys
from datetime import datetime, timedelta, timezone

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


def utc(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


class Client:
    """Returns the ledger, and records the window it was asked for."""
    def __init__(self, txns):
        self.txns, self.asked_from = txns, None

    async def get_wallet_transactions(self, start_time_us=None, page_size=200):
        self.asked_from = start_time_us
        return [t for t in self.txns
                if start_time_us is None
                or utc(t["created_at"][:19]).timestamp() * 1e6 >= start_time_us]


def tx(kind, amount, when, asset="USD"):
    return {"transaction_type": kind, "amount": amount,
            "created_at": when + "Z", "asset_symbol": asset}


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
def test_the_cycle_boundary():
    print("\n1. the window runs from the last 12:00 UTC expiry")
    check("just before expiry, still the previous cycle",
          P._pnl_cycle_start(utc("2026-12-01T11:59")), utc("2026-11-30T12:00"))
    check("at expiry, a new cycle starts",
          P._pnl_cycle_start(utc("2026-12-01T12:00")), utc("2026-12-01T12:00"))
    check("the evening belongs to the NEW cycle",
          P._pnl_cycle_start(utc("2026-12-01T18:00")), utc("2026-12-01T12:00"))
    check("and so does the next morning",
          P._pnl_cycle_start(utc("2026-12-02T03:30")), utc("2026-12-01T12:00"))


def test_an_evening_trade_is_not_split_from_its_morning_close():
    """THE POINT. 19:00 IST is 13:30 UTC — the same calendar day in UTC, the
    NEXT day in IST. Under the old window the open and its close landed in
    different figures."""
    print("\n2. an evening open and a morning close share one cycle")
    evening = P._pnl_cycle_start(utc("2026-12-01T13:30"))   # 19:00 IST
    morning = P._pnl_cycle_start(utc("2026-12-02T04:00"))   # 09:30 IST next day
    check("same cycle", evening, morning)
    ist = timezone(timedelta(hours=5, minutes=30))
    check_true("and they ARE different IST dates",
               utc("2026-12-01T13:30").astimezone(ist).date()
               != utc("2026-12-02T04:00").astimezone(ist).date())


def test_gross_and_net_come_from_one_pass():
    print("\n3. net is after fees, gross is the trading alone")
    c = Client([
        tx("cashflow", 213.06, "2026-12-01T02:00:00"),
        tx("commission", -41.20, "2026-12-01T02:00:01"),
    ])
    net, gross, fees = run(P._realized_pnl_today(c))
    check("net has the fees taken out", round(net, 2), 171.86)
    check("gross is the closes alone", round(gross, 2), 213.06)
    check("the gap is what trading cost", round(gross - net, 2), 41.20)


def test_gross_is_cashflow_only():
    """NOT "everything except commission". Settlement and funding are real P&L
    but are not trading gains, and folding them in would make the subtraction
    stop meaning anything."""
    print("\n4. gross counts cashflow, nothing else")
    c = Client([
        tx("cashflow", 100.0, "2026-12-01T02:00:00"),
        tx("settlement", 50.0, "2026-12-01T02:00:01"),
        tx("funding", -5.0, "2026-12-01T02:00:02"),
        tx("commission", -10.0, "2026-12-01T02:00:03"),
    ])
    net, gross, fees = run(P._realized_pnl_today(c))
    check("net counts all four", round(net, 2), 135.0)
    check("gross counts only the cashflow", round(gross, 2), 100.0)


def test_it_asks_the_exchange_for_the_cycle():
    print("\n5. the exchange is asked for the cycle, not the IST day")
    c = Client([tx("cashflow", 1.0, "2026-12-01T02:00:00")])
    run(P._realized_pnl_today(c))
    asked = datetime.fromtimestamp(c.asked_from / 1e6, timezone.utc)
    check("asked from the cycle start", asked, P._pnl_cycle_start())
    check_true("which is a 12:00 UTC boundary",
               asked.hour == 12 and asked.minute == 0, asked)


def test_other_assets_and_deposits_are_excluded():
    print("\n6. only USD trading entries count")
    c = Client([
        tx("cashflow", 100.0, "2026-12-01T02:00:00"),
        tx("cashflow", 999.0, "2026-12-01T02:00:01", asset="BTC"),
        tx("deposit", 5000.0, "2026-12-01T02:00:02"),
        tx("withdrawal", -500.0, "2026-12-01T02:00:03"),
    ])
    net, gross, fees = run(P._realized_pnl_today(c))
    check("a BTC-denominated entry is ignored", round(gross, 2), 100.0)
    check("and so is money moving in or out", round(net, 2), 100.0)


def test_an_unreadable_ledger_is_zero_not_a_crash():
    print("\n7. an unreadable ledger returns zeros")

    class Dead:
        async def get_wallet_transactions(self, **_k):
            raise RuntimeError("delta unreachable")

    check("all three zero", run(P._realized_pnl_today(Dead())), (0.0, 0.0, 0.0))


def test_fees_are_summed_not_derived():
    print("\n8. fees are commission and funding, counted as themselves")
    c = Client([
        tx("cashflow", 213.06, "2026-12-01T02:00:00"),
        tx("commission", -41.20, "2026-12-01T02:00:01"),
        tx("funding", -2.50, "2026-12-01T02:00:02"),
    ])
    net, gross, fees = run(P._realized_pnl_today(c))
    check("fees are the commission and the funding", round(fees, 2), -43.70)
    check("net still counts everything", round(net, 2), 169.36)
    check("gross is still the closes alone", round(gross, 2), 213.06)


def test_a_settlement_only_account_reports_no_fees():
    """THE TUSHAR CASE, 2026-12-01. The account booked +36.28 of realised with
    NOTHING closed -- the options expired and settled. gross is 0, so the old
    `gross - net` would have reported +36.28 of "fees", a cost shown as a gain
    on an account that had paid nothing."""
    print("\n9. settlement without a close is not a fee")
    c = Client([tx("settlement", 36.28, "2026-12-01T02:00:00")])
    net, gross, fees = run(P._realized_pnl_today(c))
    check("realised is the settlement", round(net, 2), 36.28)
    check("nothing closed, so gross is zero", round(gross, 2), 0.0)
    check("and no fee was paid", round(fees, 2), 0.0)
    check_true("the OLD derivation would have invented one",
               round(gross - net, 2) == -36.28)


if __name__ == "__main__":
    for t in (test_the_cycle_boundary,
              test_an_evening_trade_is_not_split_from_its_morning_close,
              test_gross_and_net_come_from_one_pass,
              test_gross_is_cashflow_only,
              test_it_asks_the_exchange_for_the_cycle,
              test_other_assets_and_deposits_are_excluded,
              test_an_unreadable_ledger_is_zero_not_a_crash,
              test_fees_are_summed_not_derived,
              test_a_settlement_only_account_reports_no_fees):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
