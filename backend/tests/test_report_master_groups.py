# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""Two masters on one login are two reports, not one.

Run:  cd backend && python tests/test_report_master_groups.py
No network, no Redis, no Supabase.

WHAT HAPPENED. Both match reports took the owner's FIRST master and treated
every follower that owner had as belonging to it:

    master = next((a for a in accounts if a.get("is_master")), None)
    followers = [a for a in accounts if not a.get("is_master") ...]

Correct for one desk, silently wrong for two. Pratik added a second master on
2026-11-28 — Dee, with Dee1 and Dee2 — and on 2026-11-30 his report graded
DEE's followers against DHWANI's master orders:

    punched 3076 against an estimated target of ~3028 (none on record)
    punched 3015 against an estimated target of ~2969 (none on record)

3076 and 3015 are Dee2 and Dee1. The master order was Dhwani's. Thirty-two
findings, a 60% headline, and the books matched perfectly all day — every leg
of all three desks, zero mismatches.

"(none on record)" was the tell: the legs ARE recorded, with targets, against
their own master. The report could not find them because it was looking under
the wrong master, fell back to deriving a target from today's balance ratio,
and then reported the ratio's drift as a copy error.

The copy engine learned this in d77fc0b — "events act only on own master's
followers". The reports were never brought along.
"""
import asyncio
import sys
from datetime import datetime, timedelta, timezone

from app.core import order_compare as oc
from app.core.fill_compare import master_groups

FAILURES = []

T0 = datetime(2026, 11, 30, 4, 30, tzinfo=timezone.utc)
START = datetime(2026, 11, 29, 18, 30, tzinfo=timezone.utc)
END = START + timedelta(days=1)
OWNER = "48cb7aae"

# Pratik's two desks, as they actually stand.
DHWANI = {"id": "m-dh", "name": "Dhwani", "is_master": True, "owner_id": OWNER,
          "environment": "demo", "api_key": "k", "api_secret": "s", "balance": 6000.0}
DHWANI1 = {"id": "f-dh1", "name": "Dhwani1", "is_master": False, "owner_id": OWNER,
           "master_id": "m-dh", "status": "active", "environment": "demo",
           "api_key": "k", "api_secret": "s", "allocation_mode": "auto_ratio",
           "balance": 5994.0}
DEE = {"id": "m-dee", "name": "Dee", "is_master": True, "owner_id": OWNER,
       "environment": "demo", "api_key": "k", "api_secret": "s", "balance": 3000.0}
DEE1 = {"id": "f-dee1", "name": "Dee1", "is_master": False, "owner_id": OWNER,
        "master_id": "m-dee", "status": "active", "environment": "demo",
        "api_key": "k", "api_secret": "s", "allocation_mode": "auto_ratio",
        "balance": 3015.0}

ALL = [DHWANI, DHWANI1, DEE, DEE1]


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


def order(oid, symbol, side, size, at, *, filled=None):
    return {"id": oid, "product_symbol": symbol, "side": side, "size": size,
            "unfilled_size": size - (size if filled is None else filled),
            "state": "closed", "order_type": "limit_order",
            "cancellation_reason": None, "stop_order_type": None,
            "created_at": at.isoformat(), "updated_at": at.isoformat(),
            "limit_price": 10.0, "average_fill_price": 10.0, "reduce_only": False}


# Dhwani sells 3000 and Dhwani1 mirrors 2997. Dee sells 3000 and Dee1
# mirrors 3015 — a bigger follower than its master, which is real.
SYM = "C-BTC-62800-301126"
BOOKS = {
    "m-dh":   [order("1727395672", SYM, "sell", 3000, T0, filled=3000)],
    "f-dh1":  [order("d1-1", SYM, "sell", 2997, T0 + timedelta(seconds=1), filled=2997)],
    "m-dee":  [order("1727500000", SYM, "sell", 3000, T0, filled=3000)],
    "f-dee1": [order("e1-1", SYM, "sell", 3015, T0 + timedelta(seconds=1), filled=3015)],
}


class _Res:
    def __init__(self, data): self.data = data


class Table:
    def __init__(self, rows): self.rows, self.f = rows, []
    def select(self, *_a, **_k): return self
    def eq(self, c, v): self.f.append((c, v)); return self
    def in_(self, c, v): self.f.append((c, [str(x) for x in v])); return self
    def execute(self):
        out = self.rows
        for c, v in self.f:
            out = [r for r in out if (str(r.get(c)) in v if isinstance(v, list)
                                      else str(r.get(c)) == str(v))]
        return _Res(out)


class DB:
    def __init__(self, accounts): self.data = {"accounts": accounts, "trade_copies": [], "trades": []}
    def table(self, n): return Table(list(self.data.get(n, [])))


def run_report(accounts, **kw):
    original = oc.fetch_account_orders

    async def fake(acc, start, end):
        return {"orders": [oc.normalise_order(o) for o in BOOKS.get(acc["id"], [])],
                "error": None}

    oc.fetch_account_orders = fake
    try:
        return asyncio.run(oc.compare_for_owner(DB(accounts), OWNER, START, END, **kw))
    finally:
        oc.fetch_account_orders = original


def verdicts(out):
    return sorted(l["verdict"] for r in out["rows"] for l in r["legs"])


def names(out):
    return sorted({l["account_name"] for r in out["rows"] for l in r["legs"]})


# ---------------------------------------------------------------------------
def test_the_grouping_itself():
    print("\n1. followers go to the master they name")
    groups, unassigned = master_groups(ALL)
    got = {g["master"]["name"]: sorted(f["name"] for f in g["followers"]) for g in groups}
    check("two desks, each with its own", got, {"Dhwani": ["Dhwani1"], "Dee": ["Dee1"]})
    check("nothing left over", unassigned, [])


def test_a_follower_naming_no_master_joins_the_only_one():
    """Every desk looked like this before a second master existed."""
    print("\n2. one master: an unnamed follower still belongs to it")
    legacy = [DHWANI, dict(DHWANI1, master_id=None)]
    groups, unassigned = master_groups(legacy)
    check("attached", [f["name"] for f in groups[0]["followers"]], ["Dhwani1"])
    check("nothing unassigned", unassigned, [])


def test_an_unnamed_follower_is_not_guessed_when_there_are_two():
    """Guessing is exactly the bug. Say so instead."""
    print("\n3. two masters: an unnamed follower is NOT guessed at")
    ambiguous = [DHWANI, DEE, dict(DEE1, master_id=None)]
    groups, unassigned = master_groups(ambiguous)
    check("left out", [a["name"] for a in unassigned], ["Dee1"])
    check_true("and attached to neither",
               all(not g["followers"] for g in groups),
               {g["master"]["name"]: len(g["followers"]) for g in groups})


def test_dees_follower_is_not_graded_against_dhwanis_master():
    """THE LIVE BUG. Dee1 punched 3015 against its OWN master's 3000, which is
    correct for its balance. Graded against Dhwani's order it reads oversized."""
    print("\n4. the 2026-11-30 false findings")
    out = run_report(ALL)
    check("only Dhwani's desk is in this report", names(out), ["Dhwani1"])
    check("and it is clean", verdicts(out), ["matched"])
    check("no errors", out["summary"]["errors"], 0)


def test_the_other_desk_is_named_not_swallowed():
    print("\n5. the report says what it does NOT cover")
    out = run_report(ALL)
    warned = " ".join(out.get("warnings") or [])
    check_true("mentions the other desk", "Dee" in warned, out.get("warnings"))
    check_true("and says it is reported separately",
               "separately" in warned, out.get("warnings"))


def test_each_desk_can_be_asked_for_by_name():
    print("\n6. the other desk reports on itself, correctly")
    out = run_report(ALL, master_id="m-dee")
    check("only Dee's desk", names(out), ["Dee1"])
    check("graded against its OWN master", verdicts(out), ["matched"])
    check("no errors", out["summary"]["errors"], 0)


def test_one_master_is_completely_unaffected():
    """Most desks have one master and must behave exactly as before."""
    print("\n7. a single-master login is unchanged")
    out = run_report([DHWANI, DHWANI1])
    check("its follower", names(out), ["Dhwani1"])
    check("clean", verdicts(out), ["matched"])
    check("and no warning about other desks", out.get("warnings") or [], [])


if __name__ == "__main__":
    for t in (test_the_grouping_itself,
              test_a_follower_naming_no_master_joins_the_only_one,
              test_an_unnamed_follower_is_not_guessed_when_there_are_two,
              test_dees_follower_is_not_graded_against_dhwanis_master,
              test_the_other_desk_is_named_not_swallowed,
              test_each_desk_can_be_asked_for_by_name,
              test_one_master_is_completely_unaffected):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
