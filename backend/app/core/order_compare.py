"""Comparing the master's ORDERS against the followers' orders.

Why this replaces the position view
-----------------------------------
The first version of this comparison graded NET POSITION per symbol. That view is
structurally incapable of finding the bugs it was built to find, because the 15s
reconciler always repairs net position. Proven on 2026-08-27: the master sold
2750 lots of P-BTC-74500, the follower's proportional share was 31, the engine
punched **62**, and the reconciler bought 31 back a minute later. Net position
ended at exactly -31, so the position view reported that symbol as MATCHED — on
the very day the double-sizing bug was doing real damage.

Anything the reconciler can fix will read as matched. So position is the wrong
unit. The order is the right one: it records what the engine actually *did*, at
the moment it did it, before anything got cleaned up.

What a row answers
------------------
One row per master order, one leg per active follower, and per leg:

* **ratio** — did the follower punch the right SIZE? Its order should be
  ``ceil(master_size x ratio)``. 62 against a target of 31 is a 2.0x
  over-punch and reads UNMATCHED here, however tidy the end position looks.
* **time diff** — how long after the master's order did the follower's go on?
* **cancels** — the master cancelling an order and the follower not (or vice
  versa) is a mismatch in its own right, invisible in fills because neither
  side traded.
* **reason** — what the engine recorded about the leg, when it recorded anything.

Sizes compare against the follower's PROPORTIONAL target, never the master's raw
lots: a follower at 1/89th is correct punching 31 against 2750.

Ladders keep their own verdict. The master splits an exit across many rungs and
the engine deliberately mirrors it as ONE ladder, so a rung with no follower
order of its own is not a miss — grading those one-to-one produced 36 false
"missing" copies on 2026-08-26. Such a rung is labelled `ladder`, which is
neutral, and the ladder's total is checked instead.

End-state position is still computed, but as a clearly-secondary read-out. It is
useful ("did the reconciler get us there in the end?") and it must never again be
mistaken for the verdict.
"""

import asyncio
import logging
import math
from datetime import datetime, timezone
from typing import Optional

from app.core.fill_compare import (  # shared primitives — same window, same maths
    IST,
    ist_day_bounds,
    today_ist,
    to_us,
    parse_ts,
    follower_ratio,
    expected_lots,
    load_engine_legs,
    fetch_account_fills,
    group_fills,
    _iso,
    _num,
)
from app.services.client_factory import client_for

logger = logging.getLogger(__name__)

# How far apart a master order and a follower order may be placed and still be
# treated as the same mirrored action when no recorded leg links them. Mirroring
# is fast (sub-second to a few seconds); this is deliberately wider so a slow
# mirror is still MATCHED-but-late rather than reported missing, since the time
# diff column is what should carry that information.
INFER_WINDOW_SEC = 120.0

# Lots of slack before a follower's order size counts as wrong. One lot: the
# sizing path ceils, so a sub-lot share rounds up by design.
SIZE_TOLERANCE = 1.0

# How far apart two master orders on the same contract and side may be and still
# be rungs of ONE laddered action.
#
# A ladder is placed as a burst: the master splits one exit across rungs and they
# go out within seconds of each other. apply_ladder_context had no window at all
# -- it grouped by (symbol, side) across the ENTIRE DAY -- so unrelated trades
# hours apart were treated as rungs of one action and graded as a group.
#
# 2026-11-25, Dhwani1: three separate C-BTC-61400 sells (10:21, 11:52 and 16:03)
# became a "3-rung ladder ... punched 355 against a target of 490". Each one on
# its own had punched EXACTLY what the engine asked for -- 98 of 98, 98 of 98,
# 159 of 159 -- and the per-order verdict for all three was `matched` until this
# pass overwrote it. Three of the seven findings on that desk were this, and
# they are the reason the report went out with a 🚨.
LADDER_WINDOW_SEC = 60.0

# Extra slack, as a percentage of the target, when the target was DERIVED from
# the balance ratio rather than read off the engine's own record.
#
# A derived target cannot be more precise than the ratio it came from, and the
# ratio moves all day: on 2026-11-25 Dhwani1's auto_ratio ran from 0.9797 to
# 0.9814 between the morning and the evening, which is five lots on a 3000-lot
# master order. Comparing an order placed at 10:00 against the ratio as it stood
# at 23:45 measures that drift and calls it a copy error -- "punched 2942 against
# a target of 2939", three lots, reported as a fault.
#
# 1% is comfortably wider than a day of drift and far narrower than anything that
# is actually wrong: the double-punch this report exists to catch (62 against a
# target of 31, 2026-08-27) is 100% out, and a missing or doubled leg more still.
# Legs WITH a recorded target keep the one-lot tolerance -- there is nothing to
# estimate, so there is nothing to forgive.
DERIVED_TOLERANCE_PCT = 1.0

MISMATCH_VERDICTS = {"missing", "oversized", "undersized", "cancel_missed", "extra"}

# Outcomes that are CORRECT — the engine did what it was supposed to. All three
# count as matched in the rate and render as matched in every view.
#
#   matched      — the follower punched the right size for this master order.
#   ladder       — this rung had no follower order of its own, which is exactly
#                  what should happen (the engine mirrors a whole ladder with one
#                  order), AND the ladder's total came out right.
#   cancelled_ok — the master cancelled and the follower cancelled too.
#
# `ladder` and `cancelled_ok` used to be excluded from the rate rather than
# counted, which read as 0% on a day with four correctly-covered rungs and one
# correctly-mirrored cancel. Excluding a right answer is not neutrality.
PASS_VERDICTS = {"matched", "ladder", "cancelled_ok"}

# Genuinely ungradable — we cannot say whether these were right or wrong, so they
# are left out of the rate in either direction rather than scored as a guess.
NEUTRAL_VERDICTS = {"skipped", "unsized", "unreadable", "not_yet", "settled"}

# Worst-first, so a master order's row takes its worst leg.
_SEVERITY = {
    "matched": 0, "cancelled_ok": 1, "ladder": 2, "settled": 3, "not_yet": 4,
    "skipped": 5,
    "unsized": 6, "extra": 7, "cancel_missed": 8, "undersized": 9,
    "oversized": 10, "missing": 11,
}


# Delta's BTC options expire at 12:00 UTC on the date carried in the symbol,
# e.g. C-BTC-63000-261126 expires 26 Nov 2026. A little slack after it, because
# settlement is written in a burst a second or two wide.
_EXPIRY_UTC_HOUR = 12
_SETTLEMENT_GRACE_SEC = 300.0


def _settlement(m: dict) -> bool:
    """Is this the exchange SETTLING an expired contract, rather than a trade?

    At expiry Delta closes every open position on the series itself. Those
    closes arrive as ordinary-looking orders on both the master's book and the
    follower's -- so the report paired them up and graded the sizes, when
    neither account placed either one and the engine was never involved.

    2026-11-26: seven of them at 12:00:00.18 to 12:00:02.47, all on the
    -261126 series that expired at that instant. Each read "punched 2939
    against an estimated target of ~2652" and they were most of what dragged
    that desk to 75%. The sizes were in fact the positions the two accounts
    held, which had been opened in proportion hours earlier.

    Told apart by the contract, not by a guess: an order stamped AT OR AFTER
    its own contract's expiry cannot be a trade in it, because the contract no
    longer exists to trade. Anything that cannot be parsed as an expiring
    symbol is graded normally.
    """
    sym = m.get("symbol") or ""
    placed = m.get("created_ts")
    if placed is None:
        return False
    parts = sym.split("-")
    if len(parts) < 4:
        return False                      # not an expiring contract
    try:
        exp = datetime.strptime(parts[-1], "%d%m%y").replace(
            hour=_EXPIRY_UTC_HOUR, tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return False
    try:
        return (placed - exp).total_seconds() >= -_SETTLEMENT_GRACE_SEC and placed >= exp
    except TypeError:
        return False                      # naive vs aware: do not guess


def _predates(m: dict, acc: dict) -> bool:
    """Was this master order placed BEFORE the follower account existed?

    A follower cannot have copied an order that was placed before it was
    created, and reporting that as a missing leg is an accusation about a
    period the account was not present for.

    2026-11-26: Dhwani2 was added mid-afternoon and the day's report graded it
    against every master order back to 18:55 the previous evening -- 36
    "missing" legs, enough to take that desk from a clean report to 39%. Two
    paper followers added at 15:36 the same day contributed 40 each. Tonight's
    report would have raised the alarm on two desks for accounts behaving
    perfectly.

    Both timestamps or nothing: an unparseable date is not evidence of
    anything, so the leg is graded normally rather than excused on a guess.
    """
    born = parse_ts(acc.get("created_at"))
    placed = m.get("created_ts")
    if born is None or placed is None:
        return False
    try:
        return placed < born
    except TypeError:
        return False          # one side naive, one aware: do not guess


def _is_open_state(state: str) -> bool:
    return (state or "").lower() in ("open", "pending")


def _cancelled(o: dict) -> bool:
    st = (o.get("state") or "").lower()
    return st in ("cancelled", "canceled") and _filled_of(o) <= 0


def _filled_of(o: dict) -> float:
    size = _num(o.get("size")) or 0.0
    unfilled = _num(o.get("unfilled_size"))
    if unfilled is not None:
        return max(0.0, size - unfilled)
    return _num(o.get("filled_size")) or 0.0


def normalise_order(o: dict) -> dict:
    """One raw order-history row → the fields the comparison reads."""
    return {
        "order_id": str(o.get("id")) if o.get("id") is not None else None,
        "symbol": o.get("product_symbol"),
        "side": (o.get("side") or "").lower(),
        "size": _num(o.get("size")) or 0.0,
        "filled": _filled_of(o),
        "state": (o.get("state") or "").lower(),
        "order_type": o.get("order_type"),
        "reduce_only": bool(o.get("reduce_only")),
        "limit_price": _num(o.get("limit_price")),
        "avg_fill_price": _num(o.get("average_fill_price")),
        "is_stop": bool(o.get("stop_order_type") or o.get("stop_price")),
        "cancel_reason": o.get("cancellation_reason") or o.get("reason"),
        "created_ts": parse_ts(o.get("created_at")),
        "updated_ts": parse_ts(o.get("updated_at")),
    }


async def fetch_account_orders(acc: dict, start: datetime, end: datetime) -> dict:
    """Orders AND fills for one account over a window.

    Both are needed: order history says what was asked for (and what was
    cancelled), fills say what actually executed. An unreachable account returns
    an explicit error — "this follower placed nothing" and "we could not read
    this follower" must never look the same.
    """
    client = client_for(acc)
    try:
        raw_orders = await client.get_order_history_range(to_us(start), to_us(end))
        orders = [normalise_order(o) for o in raw_orders if o.get("id") is not None]
        orders.sort(key=lambda o: o["created_ts"] or datetime.min.replace(tzinfo=IST))
        return {"orders": orders, "error": None}
    except Exception as e:
        logger.warning(f"order_compare: could not read orders for {acc.get('name')}: {e}")
        return {"orders": [], "error": str(e)}
    finally:
        await client.close()


def _time_diff_ms(m: dict, f: dict) -> Optional[float]:
    """Follower order placed minus master order placed, in ms.

    Negative is possible and is reported as-is: the follower's mirror can be
    acknowledged before the master's own order event comes back to us.
    """
    a, b = m.get("created_ts"), f.get("created_ts")
    if not a or not b:
        return None
    return round((b - a).total_seconds() * 1000.0, 1)


def _infer(m: dict, candidates: list, taken: set) -> Optional[dict]:
    """Nearest unclaimed follower order on the same symbol and side."""
    best, gap_best = None, None
    mt = m.get("created_ts")
    if not mt:
        return None
    for c in candidates:
        if c["order_id"] in taken:
            continue
        if c["symbol"] != m["symbol"] or c["side"] != m["side"]:
            continue
        if not c.get("created_ts"):
            continue
        gap = abs((c["created_ts"] - mt).total_seconds())
        if gap > INFER_WINDOW_SEC:
            continue
        if gap_best is None or gap < gap_best:
            best, gap_best = c, gap
    return best


def _grade(m: dict, f: Optional[dict], target: Optional[float], leg: Optional[dict],
           unreadable: bool, tol: float = SIZE_TOLERANCE, approx: bool = False,
           link: str = "") -> tuple:
    """(verdict, note) for one follower against one master order.

    `tol` is how far the size may be out before it counts; `approx` says the
    target was estimated rather than recorded, which the note must admit to.
    """
    leg_status = (leg or {}).get("status") or ""
    reason = (leg or {}).get("failure_reason") or ""

    if unreadable and f is None:
        return "unreadable", "follower orders could not be read"

    # The engine recorded this copy as SKIPPED, so it placed no mirror. Anything
    # found near it in time is therefore not one, and grading the follower's size
    # against a master order it was never meant to copy invents a finding.
    #
    # 2026-11-25, Dhwani1 on C-BTC-61000-261126: the master's sell was skipped
    # (requested 0) and, separately, the manual-exit closer flattened the
    # follower's leg. The report inferred that close as the mirror and reported
    # "punched 298 against a target of 294". A LINKED order on a skipped leg is a
    # different matter and is still graded — that one really would be unexplained.
    if leg_status == "skipped" and str(link or "").startswith("inferred"):
        f = None

    if f is None:
        if leg_status == "skipped":
            return "skipped", reason or "engine skipped this copy deliberately"
        if _cancelled(m) or m["state"] in ("cancelled", "canceled"):
            # The master cancelled without filling and the follower has no order
            # here either — nothing was owed.
            return "cancelled_ok", "master cancelled; follower had nothing to mirror"
        return "missing", reason or "no follower order for this master order"

    # The master cancelled: did the follower's mirror get cancelled too?
    if _cancelled(m):
        if _cancelled(f):
            return "cancelled_ok", "master cancelled, follower cancelled"
        if f["filled"] > 0:
            return "extra", (f"master cancelled without filling, but the follower "
                             f"filled {f['filled']:g}")
        if _is_open_state(f["state"]):
            return "cancel_missed", "master cancelled; follower's order is still resting"
        return "cancelled_ok", "master cancelled, follower not resting"

    if target is None:
        return "unsized", "no proportional target could be derived for this follower"

    placed = f["size"]
    # Say "an estimated target of ~N" when that is what it is. A reader who sees
    # a bare "target of 2939" reasonably assumes the engine asked for 2939.
    _t = (f"an estimated target of ~{target:g} (none on record)" if approx
          else f"a target of {target:g}")
    if placed > target + tol:
        mult = placed / target if target else 0
        return "oversized", (f"punched {placed:g} against {_t}"
                             + (f" ({mult:.1f}x)" if mult >= 1.5 else ""))
    if placed + tol < target:
        return "undersized", f"punched {placed:g} against {_t}"
    return "matched", ""


def compare_orders(master_orders: list, f_state: list, legs: dict) -> list:
    """One row per master order, one leg per follower."""
    rows = []
    for m in master_orders:
        mid = m["order_id"]
        # ALL the legs per follower, not the last one. A master market order
        # that fills in pieces is copied piece by piece (since 2026-11-22), so
        # ONE master order legitimately produces SEVERAL follower orders. A dict
        # keyed on account_id kept whichever leg came last and silently dropped
        # the rest, which is how a correct copy came out as a 6.3x over-punch:
        #
        #   2026-11-25 08:30:57, C-BTC-62800-251126 — the master's 3000-lot buy
        #   filled as 2588 + 410. The engine copied both: 2540 and 402. The
        #   report kept one follower order (2540) and one target (402) from
        #   DIFFERENT pieces and compared them. 2540+402 = 2942 against a target
        #   of 2944, which is the copy that actually happened.
        mid_pieces: dict = {}
        for _l in legs["by_master"].get(mid, []):
            mid_pieces.setdefault(str(_l.get("account_id")), []).append(_l)
        mid_legs = {k: v[0] for k, v in mid_pieces.items()}
        row_legs = []
        for st in f_state:
            acc = st["account"]
            leg = mid_legs.get(str(acc["id"]))

            f, link = None, None
            foid = (leg or {}).get("follower_order_id")
            if foid and str(foid) in st["by_order"]:
                f, link = st["by_order"][str(foid)], "linked"
            if f is None:
                inferred = _infer(m, st["orders"], st["taken"])
                if inferred is not None:
                    f, link = inferred, "inferred"
                    leg = leg or legs["by_follower"].get(inferred["order_id"])
            if f is not None:
                st["taken"].add(f["order_id"])

            requested = _num((leg or {}).get("requested_quantity"))
            # WHAT THE ENGINE ASKED FOR, when we recorded it. Deriving the
            # target from today's balance ratio and comparing it against an
            # order placed hours ago measures the ratio's drift, not the copy.
            #
            # 2026-11-25: Dhwani1 "under-punched 2942 against a target of 2944"
            # and JD algo3 "over-punched 2998 against a target of 2996" — both
            # off by two, in OPPOSITE directions, on the same day. Neither copy
            # was wrong; the balances had moved since. Thirteen of fifteen
            # findings that day were this, and the report went out with a 🚨 on
            # two of three desks. A report that cries wolf stops being read,
            # which costs more than the report is worth.
            #
            # trade_copies.requested_quantity is the engine's own number at
            # placement and is already loaded for display; only the comparison
            # was still guessing. Falls back to deriving when there is no leg on
            # record, which is itself reported as a finding.
            # Sum the pieces when there are several: comparing one piece's
            # order against another piece's target is the mistake above.
            _pieces = mid_pieces.get(str(acc["id"]), [])
            if len(_pieces) > 1:
                _req = sum(_num(pc.get("requested_quantity")) or 0 for pc in _pieces)
                _placed = sum(
                    (st["by_order"].get(str(pc.get("follower_order_id"))) or {}).get("size") or 0
                    for pc in _pieces)
                if _req and _placed:
                    requested = _req
                    f = dict(f or {}, size=_placed)
                    link = f"{link or 'linked'} ({len(_pieces)} pieces)"
            if requested:
                target, basis = requested, "recorded at placement"
                _tol, _approx = SIZE_TOLERANCE, False
            else:
                target, basis = expected_lots(m["size"], acc, st["master"])
                basis = f"derived — {basis}"
                _approx = True
                _tol = max(SIZE_TOLERANCE,
                           abs(target or 0.0) * DERIVED_TOLERANCE_PCT / 100.0)

            if _settlement(m):
                # The exchange closed an expired contract on both books. No
                # copy was owed and none was made -- see _settlement.
                verdict, note = "settled", (
                    "the exchange settled this contract at expiry — not a copy")
                f, link = None, None
            elif _predates(m, acc):
                # The account did not exist yet. Not a missing copy, and not
                # scored in either direction -- see _predates.
                verdict, note = "not_yet", (
                    "this follower was added after the master placed this order")
                f, link = None, None
            else:
                verdict, note = _grade(m, f, target, leg, bool(st["error"]),
                                       tol=_tol, approx=_approx, link=link or "")
            if verdict == "skipped":
                # _grade disowned the inferred order (see the skipped-leg note
                # there). Drop it from the row too, so the report does not print
                # an order and a link for a copy it has just said did not happen.
                f, link = None, None
            ratio_actual = (f["size"] / m["size"]) if (f and m["size"]) else None

            row_legs.append({
                "account_id": acc["id"],
                "account_name": acc.get("name"),
                "verdict": verdict,
                "note": note,
                "link": link,
                "follower_order_id": f["order_id"] if f else None,
                "placed_lots": f["size"] if f else None,
                "filled_lots": f["filled"] if f else None,
                "target_lots": target,
                "target_basis": basis,
                "requested_lots": requested,
                "ratio_actual": round(ratio_actual, 6) if ratio_actual is not None else None,
                "ratio_target": st["ratio"],
                "state": f["state"] if f else None,
                "placed_at": _iso(f.get("created_ts")) if f else None,
                "time_diff_ms": _time_diff_ms(m, f) if f else None,
                "leg_status": (leg or {}).get("status"),
                "leg_reason": (leg or {}).get("failure_reason"),
            })

        worst = max((l["verdict"] for l in row_legs),
                    key=lambda v: _SEVERITY.get(v, 4), default="matched")
        rows.append({
            "master_order_id": mid,
            "symbol": m["symbol"],
            "side": m["side"],
            "master_lots": m["size"],
            "master_filled": m["filled"],
            "master_state": m["state"],
            "order_type": m["order_type"],
            "reduce_only": m["reduce_only"],
            "is_stop": m["is_stop"],
            "limit_price": m["limit_price"],
            "cancel_reason": m["cancel_reason"],
            "placed_at": _iso(m.get("created_ts")),
            # Epoch seconds, for apply_ladder_context. `placed_at` is a display
            # string; this is the same instant as a number, and JSON-safe.
            "placed_ts": (m["created_ts"].timestamp()
                          if m.get("created_ts") else None),
            "status": worst,
            "legs": row_legs,
        })
    return rows


def apply_ladder_context(rows: list, f_state: list) -> None:
    """Neutralise per-rung verdicts inside a laddered action.

    The master splits one exit across many rungs and the engine mirrors it as ONE
    ladder, so the follower's single cover order pairs with whichever rung it
    happened to land near: that rung reads oversized (it carries every rung's
    lots) and the rest read missing (they have no order of their own). Both are
    artefacts of pairing one order against N, not findings — grading them
    literally produced 36 false "missing" copies on 2026-08-26.

    So for a laddered group the legs become `ladder` (neutral) when the ladder's
    TOTAL is right, and carry the total's verdict when it is not. A single-rung
    action is untouched: there the per-order verdict is the whole truth, which is
    exactly what catches a 62-against-31 double-punch.
    """
    buckets: dict = {}
    for r in rows:
        buckets.setdefault((r["symbol"], r["side"]), []).append(r)

    # ONE ACTION, not one symbol-and-side for the whole day. Rungs of a ladder go
    # out together; orders separated by more than LADDER_WINDOW_SEC are separate
    # trades and must be graded separately. A row with no timestamp cannot be
    # placed in time, so it stays with the run it arrived in rather than silently
    # starting a new one.
    groups: list = []
    for (symbol, side), bucket in buckets.items():
        bucket = sorted(bucket, key=lambda r: (r.get("placed_ts") or 0.0))
        run = [bucket[0]]
        for r in bucket[1:]:
            prev, here = run[-1].get("placed_ts"), r.get("placed_ts")
            if prev is not None and here is not None and (here - prev) > LADDER_WINDOW_SEC:
                groups.append((symbol, side, run))
                run = [r]
            else:
                run.append(r)
        groups.append((symbol, side, run))

    for symbol, side, grp in groups:
        if len(grp) < 2:
            continue                      # not a ladder — leave it alone
        for st in f_state:
            acc_id = st["account"]["id"]
            legs = [l for r in grp for l in r["legs"] if l["account_id"] == acc_id]
            if not legs:
                continue
            # WHAT THIS ACCOUNT ACTUALLY OWED, which is not the same as what the
            # master traded. A rung the engine deliberately SKIPPED -- or that
            # predates the account, or that the exchange settled -- owed this
            # follower nothing, so counting the master's lots for it inflates
            # the target and reports a shortfall that was never a shortfall.
            #
            # 2026-11-26, C-BTC-66800: the master sold 1034 and then 238 two
            # seconds later. Dhwani1 mirrored the first exactly (1014 of 1014,
            # recorded) and the engine skipped the second with "already at
            # target 1014 (holds 1014)". The group still charged it for all
            # 1272 and reported "punched 1014 against a target of 1125" --
            # against a leg that was perfect and a rung it was never asked to
            # copy. It also forced the DERIVED total, because the skipped rung
            # carries a recorded target of 0.
            _owed = {id(l): r["master_lots"] for r in grp for l in r["legs"]
                     if l["account_id"] == acc_id}
            _live_legs = [l for l in legs if l["verdict"] not in NEUTRAL_VERDICTS]
            if not _live_legs:
                continue              # nothing in this group was owed at all
            master_total = sum(_owed.get(id(l)) or 0 for l in _live_legs)
            legs = _live_legs
            placed_total = sum(l["placed_lots"] or 0 for l in legs)
            # WHAT THE ENGINE ASKED FOR, rung by rung, when every rung has it on
            # record. Deriving the group's target from today's balance ratio
            # measures the ratio's drift since, exactly as the per-order
            # comparison used to (see the note on `requested` in compare_orders)
            # -- this pass was the last place still guessing.
            #
            # 2026-11-25, Dhwani1 on C-BTC-66000: "punched 5887 against a target
            # of 5878". The two rungs recorded 2943 and 2944, which is 5887 --
            # the engine placed precisely what it asked for, and the 9-lot
            # "excess" was the ratio having moved during the day.
            #
            # Falls back to deriving when any rung lacks a recorded target, which
            # is the genuine single-order-covers-N-rungs ladder this function was
            # written for.
            _recorded = [l.get("target_lots") for l in legs
                         if str(l.get("target_basis") or "").startswith("recorded")
                         and l.get("target_lots") is not None
                         and l.get("placed_lots") is not None]
            if len(_recorded) == len(legs):
                target_total = float(sum(_recorded))
            else:
                target_total, _ = expected_lots(master_total, st["account"], st["master"])
            if target_total is None:
                continue
            # Each rung may round up by just under a lot, so N rungs can carry
            # N-1 lots of legitimate rounding.
            allowance = SIZE_TOLERANCE + max(0, len(grp) - 1)
            if placed_total > target_total + allowance:
                verdict = "oversized"
                note = (f"{len(grp)}-rung ladder on {symbol} {side}: punched "
                        f"{placed_total:g} against a target of {target_total:g}")
            elif placed_total + SIZE_TOLERANCE < target_total:
                verdict = "undersized"
                note = (f"{len(grp)}-rung ladder on {symbol} {side}: punched "
                        f"{placed_total:g} against a target of {target_total:g}")
            else:
                verdict = "ladder"
                note = (f"part of a {len(grp)}-rung ladder on {symbol} {side} — the "
                        f"total is right ({placed_total:g} of {target_total:g})")
            for l in legs:
                # `not_yet` and the other neutral verdicts are statements about
                # whether the leg can be judged AT ALL, which a group total has
                # no standing to overrule.
                if l["verdict"] in MISMATCH_VERDICTS or l["verdict"] == "matched":
                    l["verdict"] = verdict
                    l["note"] = note
        for r in grp:
            r["status"] = max((l["verdict"] for l in r["legs"]),
                              key=lambda v: _SEVERITY.get(v, 4), default="matched")


def summarise(rows: list, f_state: list, extra_orders: list) -> dict:
    all_legs = [l for r in rows for l in r["legs"]]
    by_verdict: dict = {}
    for l in all_legs:
        by_verdict[l["verdict"]] = by_verdict.get(l["verdict"], 0) + 1

    diffs = sorted(l["time_diff_ms"] for l in all_legs if l.get("time_diff_ms") is not None)

    def pct(p):
        if not diffs:
            return None
        return diffs[min(len(diffs) - 1, max(0, int(round((len(diffs) - 1) * p))))]

    def rate(items):
        """Of the legs we could actually judge, how many were right."""
        graded = [i for i in items
                  if i["verdict"] in MISMATCH_VERDICTS or i["verdict"] in PASS_VERDICTS]
        if not graded:
            return None
        passed = sum(1 for i in graded if i["verdict"] in PASS_VERDICTS)
        return round(passed / len(graded) * 100, 2)

    per_follower = []
    for st in f_state:
        fid = st["account"]["id"]
        mine = [l for l in all_legs if l["account_id"] == fid]
        d = sorted(l["time_diff_ms"] for l in mine if l.get("time_diff_ms") is not None)
        counts: dict = {}
        for l in mine:
            counts[l["verdict"]] = counts.get(l["verdict"], 0) + 1
        per_follower.append({
            "account_id": fid,
            "account_name": st["account"].get("name"),
            "ratio": st["ratio"],
            "ratio_basis": st["ratio_basis"],
            "orders": len(mine),
            "by_verdict": counts,
            "errors": sum(counts.get(v, 0) for v in MISMATCH_VERDICTS),
            "matched": sum(counts.get(v, 0) for v in PASS_VERDICTS),
            "graded": sum(counts.get(v, 0) for v in PASS_VERDICTS | MISMATCH_VERDICTS),
            "match_rate_pct": rate(mine),
            "avg_time_diff_ms": round(sum(d) / len(d), 1) if d else None,
            "median_time_diff_ms": d[len(d) // 2] if d else None,
            "max_time_diff_ms": max(d) if d else None,
            "unreadable": bool(st["error"]),
        })

    r = rate(all_legs)
    return {
        "master_orders": len(rows),
        "legs": len(all_legs),
        "by_verdict": by_verdict,
        "matched": sum(by_verdict.get(v, 0) for v in PASS_VERDICTS),
        "graded": sum(by_verdict.get(v, 0)
                      for v in PASS_VERDICTS | MISMATCH_VERDICTS),
        "errors": sum(by_verdict.get(v, 0) for v in MISMATCH_VERDICTS),
        # None when NOTHING WAS GRADED, not 100. A desk whose every leg was
        # settled at expiry, or placed before its follower existed, had no copy
        # judged either way -- and reporting that as "100% match" is a claim the
        # report cannot support. Tushar's desk read 100% on zero graded legs.
        # The per-follower rate has always been honest about this (it renders
        # "—"); only the headline was rounding nothing up to perfect.
        "match_rate_pct": r,
        "avg_time_diff_ms": round(sum(diffs) / len(diffs), 1) if diffs else None,
        "median_time_diff_ms": pct(0.5),
        "p95_time_diff_ms": pct(0.95),
        "max_time_diff_ms": diffs[-1] if diffs else None,
        "time_diff_samples": len(diffs),
        "per_follower": per_follower,
        "extra_follower_orders": len(extra_orders),
    }


async def compare(accounts: list, start: datetime, end: datetime, db=None) -> dict:
    master = next((a for a in accounts if a.get("is_master")), None)
    followers = [a for a in accounts
                 if not a.get("is_master") and a.get("status") == "active"]
    excluded = [a for a in accounts
                if not a.get("is_master") and a.get("status") != "active"]

    window = {"start": _iso(start), "end": _iso(end), "timezone": "Asia/Kolkata (IST)"}
    excluded_out = [{
        "id": a["id"], "name": a.get("name"), "status": a.get("status"),
        "reason": f"status is {a.get('status')!r} — the engine does not copy to it",
    } for a in excluded]

    if not master:
        return {"window": window, "master": None, "followers": [], "rows": [],
                "excluded_followers": excluded_out, "extra_follower_orders": [],
                "position": [], "summary": summarise([], [], []),
                "warnings": ["No master account configured — nothing to compare against."]}

    results = await asyncio.gather(
        fetch_account_orders(master, start, end),
        *[fetch_account_orders(f, start, end) for f in followers],
    )
    m_res, f_res = results[0], list(results[1:])

    warnings = []
    if m_res["error"]:
        warnings.append(f"Master '{master.get('name')}' orders unreadable: {m_res['error']}")
    for f, r in zip(followers, f_res):
        if r["error"]:
            warnings.append(f"Follower '{f.get('name')}' orders unreadable: {r['error']}")

    # Protective stop/bracket orders are jittered per follower by design and are
    # not one-for-one mirrors, so they are excluded from the size comparison
    # rather than reported as endless mismatches.
    master_orders = [o for o in m_res["orders"] if not o["is_stop"]]

    f_state = []
    for f, r in zip(followers, f_res):
        ratio, why = follower_ratio(f, master)
        f_state.append({
            "account": f, "master": master,
            "orders": [o for o in r["orders"] if not o["is_stop"]],
            "by_order": {o["order_id"]: o for o in r["orders"]},
            "taken": set(), "error": r["error"],
            "ratio": round(ratio, 6) if ratio is not None else None,
            "ratio_basis": why,
        })

    legs = load_engine_legs(
        db,
        [o["order_id"] for o in master_orders],
        [o["order_id"] for st in f_state for o in st["orders"]],
    )

    rows = compare_orders(master_orders, f_state, legs)
    apply_ladder_context(rows, f_state)

    # Follower orders no master order accounts for, on a symbol the master never
    # traded. A symbol the master DID trade is covered by the rows above.
    master_keys = {o["symbol"] for o in master_orders}
    extra = []
    for st in f_state:
        for o in st["orders"]:
            if o["symbol"] in master_keys or o["order_id"] in st["taken"]:
                continue
            extra.append({
                "account_id": st["account"]["id"],
                "account_name": st["account"].get("name"),
                "follower_order_id": o["order_id"],
                "symbol": o["symbol"], "side": o["side"],
                "lots": o["size"], "filled": o["filled"], "state": o["state"],
                "placed_at": _iso(o.get("created_ts")),
                "explanation": "master never traded this symbol today",
            })
    extra.sort(key=lambda x: x["placed_at"] or "")

    return {
        "window": window,
        "master": {
            "id": master["id"], "name": master.get("name"),
            "environment": master.get("environment"),
            "order_count": len(master_orders),
            "lots": round(sum(o["size"] for o in master_orders), 8),
            "unreadable": bool(m_res["error"]),
        },
        "followers": [{
            "id": st["account"]["id"], "name": st["account"].get("name"),
            "ratio": st["ratio"], "ratio_basis": st["ratio_basis"],
            "order_count": len(st["orders"]),
            "unreadable": bool(st["error"]),
        } for st in f_state],
        "rows": rows,
        "excluded_followers": excluded_out,
        "extra_follower_orders": extra,
        "summary": summarise(rows, f_state, extra),
        "warnings": warnings,
    }


async def compare_for_group(db, group: dict, start: datetime, end: datetime,
                            day=None) -> dict:
    """One MASTER and its own followers, which is the only honest unit here.

    `compare` takes the first master in the list it is handed and treats every
    non-master in that list as its follower, so handing it exactly one group
    is all this needs to do — the pairing was never wrong, the list was.
    """
    accounts = [group["master"]] + list(group.get("followers") or [])
    out = await compare(accounts, start, end, db=db)
    out["owner_id"] = group["master"].get("owner_id")
    out["master_id"] = group["master"].get("id")
    if day is not None:
        out["window"]["date"] = day.isoformat()
    return out


async def compare_for_day(db, owner_id: str, day, master_id=None) -> dict:
    """An owner's day. With `master_id`, only that desk.

    WITHOUT master_id AND WITH MORE THAN ONE MASTER this used to compare every
    follower the owner had against whichever master sorted first — 32 false
    findings for Pratik on 2026-11-30, when Dee's followers were graded
    against Dhwani's orders. It now reports on the owner's first group and
    says so, rather than quietly mixing two desks; the daily report iterates
    the groups itself and never takes this path.
    """
    from app.core.fill_compare import owner_accounts, master_groups
    start, end = ist_day_bounds(day)
    groups, unassigned = master_groups(owner_accounts(db, owner_id))
    group = _pick_group(groups, master_id)
    if group is None:
        out = await compare([], start, end, db=db)
        out["window"]["date"] = day.isoformat()
        out["owner_id"] = owner_id
        return out
    out = await compare_for_group(db, group, start, end, day=day)
    _note_other_desks(out, groups, group, unassigned)
    return out


async def compare_for_owner(db, owner_id: str, start: datetime, end: datetime,
                            master_id=None) -> dict:
    """As compare_for_day, for an arbitrary window (the dashboard's view)."""
    from app.core.fill_compare import owner_accounts, master_groups
    groups, unassigned = master_groups(owner_accounts(db, owner_id))
    group = _pick_group(groups, master_id)
    if group is None:
        out = await compare([], start, end, db=db)
        out["owner_id"] = owner_id
        return out
    out = await compare_for_group(db, group, start, end)
    _note_other_desks(out, groups, group, unassigned)
    return out


def _pick_group(groups: list, master_id):
    if not groups:
        return None
    if master_id:
        return next((g for g in groups
                     if str(g["master"].get("id")) == str(master_id)), None)
    return groups[0]


def _note_other_desks(out: dict, groups: list, chosen: dict, unassigned: list) -> None:
    """Say what is NOT in this report, rather than folding it in silently."""
    others = [g["master"].get("name") for g in groups if g is not chosen]
    if others:
        out.setdefault("warnings", []).append(
            "This covers %s only. Also on this login: %s — reported separately."
            % (chosen["master"].get("name"), ", ".join(str(o) for o in others)))
    if unassigned:
        out.setdefault("warnings", []).append(
            "Not graded, because they name no master and this login has more "
            "than one: %s." % ", ".join(str(a.get("name")) for a in unassigned))
