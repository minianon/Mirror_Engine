# Runnable from anywhere: put backend/ (the `app` package) on the path.
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
"""The cashflow a group totals is the cashflow its rows show.

Run:  cd backend && python tests/test_cashflow_rollup.py
No network, no Redis, no Supabase.

2026-12-01. The dashboard showed a group cashflow of -845.31 over two
accounts reading +4.12 and +3.84. TWO faults, and it took both:

1. `_format_live_position` sets `realized_cashflow`, but the endpoint declares
   `response_model=List[PositionResponse]` and PositionResponse did not have
   the field -- so FastAPI stripped it on the way out. The browser never saw
   it. This is the same trap already recorded twice in this codebase: a
   response_model silently drops what it does not know about, and the symptom
   appears somewhere else entirely.

2. Seeing no cashflow, the client fell back to deriving it from the entry
   premium -- off `quantity`, which the payload carries UNSIGNED, the
   direction being in `side`. Every short then read as a debit.

Either fault alone is survivable: with the field present the fallback never
runs, and with a signed fallback the number would still have been right. Both
together turned a +7.96 credit into an -845.31 debit. Both are pinned here.
"""
import sys

from app.api.positions import _format_live_position
from app.models.position import PositionResponse

FAILURES = []


def check(name, got, want):
    ok = got == want
    print("  " + ("PASS" if ok else "FAIL") + "  " + name
          + ("" if ok else "  got %r, want %r" % (got, want)))
    if not ok:
        FAILURES.append(name)


# The three legs JD algo4 actually held, with Delta's own cashflow figures.
LEGS = [
    dict(product_symbol="P-BTC-55600-021226", size=2700, entry_price=11,
         mark_price=12.89, realized_cashflow=-29.70),
    dict(product_symbol="P-BTC-57400-021226", size=-3200, entry_price=67,
         mark_price=73.97, realized_cashflow=214.40),
    dict(product_symbol="P-BTC-60200-021226", size=530, entry_price=338,
         mark_price=369.25, realized_cashflow=-180.58),
]


def formatted(legs):
    out = []
    for leg in legs:
        leg = dict(leg)
        leg["product"] = {"contract_value": 0.001}
        f = _format_live_position("acc-1", "JD algo4", leg)
        if f:
            out.append(f)
    return out


def test_the_field_survives_the_response_model():
    """FAULT 1. The endpoint returns List[PositionResponse]; anything the model
    does not declare is dropped silently, with no error anywhere."""
    print("\n1. realized_cashflow survives serialisation")
    check_field = "realized_cashflow" in PositionResponse.model_fields
    check("PositionResponse declares it", check_field, True)
    row = formatted(LEGS)[0]
    served = PositionResponse(**row).model_dump()
    check("and it is still there after the model", served.get("realized_cashflow"), -29.70)


def test_the_rollup_equals_the_rows():
    print("\n2. the total is the sum of the rows")
    rows = formatted(LEGS)
    per_row = [r["realized_cashflow"] for r in rows]
    check("each row is Delta's own figure", [round(v, 2) for v in per_row],
          [-29.70, 214.40, -180.58])
    check("and they total the account's cashflow", round(sum(per_row), 2), 4.12)


def test_a_short_is_a_credit_not_a_debit():
    """FAULT 2, at the source: the fallback only fires when Delta sends no
    cashflow, and it must still know a short SOLD the premium."""
    print("\n3. with no figure from Delta, a short still reads as cash IN")
    legs = [dict(l) for l in LEGS]
    for l in legs:
        l.pop("realized_cashflow")
    rows = formatted(legs)
    short = [r for r in rows if r["side"] == "short"][0]
    check_true = short["realized_cashflow"] > 0
    check("the short leg is a credit", check_true, True)
    check("worth the premium it sold", round(short["realized_cashflow"], 2), 214.40)
    total = round(sum(r["realized_cashflow"] for r in rows), 2)
    check("and the account is still in credit overall", total > 0, True)
    print("     (reading quantity unsigned instead gives %.2f)"
          % sum(-(abs(l["size"]) * 0.001 * l["entry_price"]) for l in legs))


def test_quantity_alone_is_not_enough_to_know_the_sign():
    """Why the fallback cannot just use `quantity`: the payload hands out the
    ABSOLUTE figure, and the direction lives in `side`."""
    print("\n4. the served payload keeps quantity unsigned")
    short = [r for r in formatted(LEGS) if r["side"] == "short"][0]
    check("quantity is absolute", short["quantity"], 3200.0)
    check("the direction is in side", short["side"], "short")


if __name__ == "__main__":
    for t in (test_the_field_survives_the_response_model,
              test_the_rollup_equals_the_rows,
              test_a_short_is_a_credit_not_a_debit,
              test_quantity_alone_is_not_enough_to_know_the_sign):
        t()
    print("\n" + ("ALL PASS" if not FAILURES
                  else "FAILURES: %d  %s" % (len(FAILURES), FAILURES)))
    sys.exit(1 if FAILURES else 0)
