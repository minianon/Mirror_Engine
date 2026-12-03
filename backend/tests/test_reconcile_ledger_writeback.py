# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""The reconciler recovered a leg the live copy failed — so the trade_copies
ledger must stop calling that leg 'failed'.

From the 2026-12-03 incident: the live copy of three large ITM shorts was
rejected by the exchange and written 'failed'; the 10s position reconciler then
opened all three, so the followers held them in full — but the dashboard still
showed 'failed' because the recovery was never written back. _mark_recovered_in_
ledger closes that gap. Reporting only: it must never raise.

No network, no Redis, no Supabase — a tiny in-memory fake of the query chain.
"""
import sys
from datetime import datetime, timedelta, timezone

FAILURES = 0


def check(label, got, want):
    global FAILURES
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + ("" if ok else f"  got {got!r}, want {want!r}"))
    if not ok:
        FAILURES += 1


# ----------------------------------------------------------- tiny Supabase fake
class _Res:
    def __init__(self, data):
        self.data = data


class FakeTable:
    """Supports exactly the chain _mark_recovered_in_ledger uses:
    select/eq/gte/in_/order/limit/execute, and update/eq/execute."""

    def __init__(self, rows):
        self._rows = rows                 # the live list (updates mutate it)
        self._view = list(rows)
        self._op = "select"
        self._payload = None
        self._order = None
        self._desc = False
        self._limit = None

    def select(self, *_cols):
        self._op = "select"
        return self

    def update(self, payload):
        self._op = "update"
        self._payload = payload
        return self

    def eq(self, col, val):
        self._view = [r for r in self._view if r.get(col) == val]
        return self

    def gte(self, col, val):
        self._view = [r for r in self._view if str(r.get(col, "")) >= str(val)]
        return self

    def in_(self, col, vals):
        s = set(vals)
        self._view = [r for r in self._view if r.get(col) in s]
        return self

    def order(self, col, desc=False):
        self._order = col
        self._desc = desc
        return self

    def limit(self, n):
        self._limit = n
        return self

    def execute(self):
        if self._op == "update":
            for r in self._view:
                r.update(self._payload)
            return _Res(list(self._view))
        rows = self._view
        if self._order:
            rows = sorted(rows, key=lambda r: r.get(self._order, ""), reverse=self._desc)
        if self._limit is not None:
            rows = rows[: self._limit]
        return _Res(rows)


class FakeDB:
    def __init__(self, store):
        self.store = store

    def table(self, name):
        return FakeTable(self.store.setdefault(name, []))


def _engine(store):
    from app.core.copy_engine import CopyEngine
    eng = CopyEngine.__new__(CopyEngine)
    eng.db = FakeDB(store)
    return eng


def _iso(dt):
    return dt.isoformat()


SYM = "C-BTC-56800-031226"
NOW = datetime.now(timezone.utc)
RECENT = _iso(NOW - timedelta(seconds=40))


# ------------------------------------------------------- 1. a failed leg is fixed
def test_failed_leg_is_marked_recovered():
    print("\n1. A FAILED LEG THE RECONCILER OPENED IS NO LONGER 'failed'")
    store = {
        "trades": [{"id": "t1", "symbol": SYM, "created_at": RECENT}],
        "trade_copies": [{
            "id": "c1", "trade_id": "t1", "account_id": "fol-1",
            "status": "failed", "quantity": 0, "created_at": RECENT,
            "failure_reason": "Not filled: no liquidity ...",
        }],
    }
    _engine(store)._mark_recovered_in_ledger("fol-1", SYM, 3561, "reconciler opened sell 3561")
    row = store["trade_copies"][0]
    check("status flipped failed -> filled", row["status"], "filled")
    check("recovered quantity recorded", row["quantity"], 3561)
    check("reason says it was recovered", "recovered by reconciler" in row["failure_reason"], True)


# --------------------------------------------- 2. the RIGHT account/symbol only
def test_only_this_followers_failed_leg_is_touched():
    print("\n2. ANOTHER FOLLOWER'S / ANOTHER SYMBOL'S LEG IS LEFT ALONE")
    store = {
        "trades": [
            {"id": "t1", "symbol": SYM, "created_at": RECENT},
            {"id": "t2", "symbol": "C-BTC-57000-031226", "created_at": RECENT},
        ],
        "trade_copies": [
            {"id": "c1", "trade_id": "t1", "account_id": "fol-1", "status": "failed",
             "quantity": 0, "created_at": RECENT, "failure_reason": "x"},
            {"id": "c2", "trade_id": "t1", "account_id": "fol-2", "status": "failed",
             "quantity": 0, "created_at": RECENT, "failure_reason": "x"},   # other follower
            {"id": "c3", "trade_id": "t2", "account_id": "fol-1", "status": "failed",
             "quantity": 0, "created_at": RECENT, "failure_reason": "x"},   # other symbol
        ],
    }
    _engine(store)._mark_recovered_in_ledger("fol-1", SYM, 3561, "note")
    by = {r["id"]: r for r in store["trade_copies"]}
    check("this follower+symbol is recovered", by["c1"]["status"], "filled")
    check("other follower untouched", by["c2"]["status"], "failed")
    check("other symbol untouched", by["c3"]["status"], "failed")


# ------------------------------------------ 3. nothing failed -> nothing changes
def test_no_failed_row_is_a_noop():
    print("\n3. NO FAILED ROW (e.g. WS-dropped entry) IS A SAFE NO-OP")
    store = {
        "trades": [{"id": "t1", "symbol": SYM, "created_at": RECENT}],
        "trade_copies": [{"id": "c1", "trade_id": "t1", "account_id": "fol-1",
                          "status": "filled", "quantity": 10, "created_at": RECENT}],
    }
    _engine(store)._mark_recovered_in_ledger("fol-1", SYM, 3561, "note")
    check("an already-filled row is not disturbed", store["trade_copies"][0]["quantity"], 10)


# -------------------------------------- 4. a stale (>6h) failure is NOT revived
def test_stale_failure_outside_window_is_ignored():
    print("\n4. A FAILURE OLDER THAN THE 6h WINDOW IS NOT TOUCHED")
    old = _iso(NOW - timedelta(hours=9))
    store = {
        "trades": [{"id": "t1", "symbol": SYM, "created_at": old}],
        "trade_copies": [{"id": "c1", "trade_id": "t1", "account_id": "fol-1",
                          "status": "failed", "quantity": 0, "created_at": old,
                          "failure_reason": "x"}],
    }
    _engine(store)._mark_recovered_in_ledger("fol-1", SYM, 3561, "note")
    check("old failure stays failed", store["trade_copies"][0]["status"], "failed")


# ------------------------------------------------ 5. a db error cannot propagate
def test_db_error_never_raises():
    print("\n5. A LEDGER HICCUP NEVER DISTURBS THE RECOVERY")
    class Boom:
        def table(self, *_):
            raise RuntimeError("supabase down")
    from app.core.copy_engine import CopyEngine
    eng = CopyEngine.__new__(CopyEngine)
    eng.db = Boom()
    raised = False
    try:
        eng._mark_recovered_in_ledger("fol-1", SYM, 3561, "note")
    except Exception:
        raised = True
    check("swallows the error", raised, False)


if __name__ == "__main__":
    test_failed_leg_is_marked_recovered()
    test_only_this_followers_failed_leg_is_touched()
    test_no_failed_row_is_a_noop()
    test_stale_failure_outside_window_is_ignored()
    test_db_error_never_raises()
    print(f"\n{'ALL PASSED' if FAILURES == 0 else f'FAILURES: {FAILURES}'}")
    sys.exit(1 if FAILURES else 0)
