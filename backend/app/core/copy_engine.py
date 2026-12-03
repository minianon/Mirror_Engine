import logging
import asyncio
import hashlib
import os
import time
from datetime import datetime
from typing import List, Dict, Any
from app.database import db
from app.websocket.socket_manager import socket_manager
from app.core.risk_engine import RiskEngine
from app.core.order_executor import order_executor
from app.core import leg_locks
from app.core import order_ledger as ledger
from app.core import ladder
from app.core import order_history as oh
from app.services.delta_client import DeltaClient
from app.services.paper_client import is_paper
from app.services import telegram_client as tg

logger = logging.getLogger(__name__)


def _master_order_age(event: dict | None) -> float | None:
    """Seconds since the MASTER placed this order, or None if it cannot be told.

    None means "no idea", and every caller must treat that as "say something"
    rather than "stay quiet" — a missing timestamp is not evidence that
    anything is fine.
    """
    raw = (event or {}).get("master_order_created_at")
    if raw in (None, ""):
        return None
    try:
        from app.core.fill_compare import parse_ts
        dt = parse_ts(raw)
        if dt is None:
            return None
        from datetime import datetime, timezone
        return max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
    except Exception:
        return None


def _nothing_to_protect(exc, body: str = "") -> bool:
    """Did Delta refuse a bracket because the leg is already FLAT?

    `no_open_position` is not a failure. It means the position went away
    between the engine deciding it needed cover and the bracket reaching the
    exchange — most often because the master closed the leg by hand, which the
    engine then mirrors a second or two later anyway.

    2026-11-30 produced three of these, for Dee1, Dee2 and JD algo3, each one
    to two seconds before "Master exited ... MANUALLY — closing their legs
    now". All three were logged at ERROR, and the sync_protection path also
    Telegrams a "Mirror Failed" for them: an alert about a stop that was not
    placed on a position that no longer exists. Alerts that turn out to be
    nothing are how a channel stops being read.
    """
    return "no_open_position" in (body or "") or "no_open_position" in str(exc)


def _short_reason(exc, body: str = "") -> str:
    """Turn a Delta error into a short human reason for a notification."""
    import json as _json
    if body:
        try:
            j = _json.loads(body)
            err = (j or {}).get("error")
            if isinstance(err, dict):
                code = err.get("code") or err.get("message")
                if code:
                    return str(code).replace("_", " ")
            if isinstance(err, str):
                return err.replace("_", " ")
        except Exception:
            pass
    s = str(exc)
    return (s[:120] + "…") if len(s) > 120 else s

# If a mirrored LIMIT order hasn't filled after this window (checked twice:
# wait, then retry-wait), escalate it to a full-or-nothing market order.
ESCALATE_WAIT_SEC = 5

# How far a follower's SL/TP sits from the master's when the master account has
# not set its own tp_sl_offset. In price units, against triggers that fire on
# spot_price (~70,000 on BTC), so 50 is ~0.07%.
#
# Replaces the old deterministic +/-(0..20) hash jitter as the default. That was
# never chosen — it was a magic number nobody could see or tune — and 0..20
# meant some followers landed within a couple of points of the master, which is
# close enough to trigger in the same instant and defeats the point.
DEFAULT_TP_SL_OFFSET = 50.0

# How long one escalation's claim on a follower order lives. Comfortably longer
# than an escalation takes (a sleep plus a few REST calls) so a task killed
# mid-flight cannot leave the claim held, and short enough that it never
# outlives the order it guards.
ESCALATION_CLAIM_TTL = int(os.getenv("ESCALATION_CLAIM_TTL", "120"))

# A copied ENTRY is only "fresh" if the master's entry happened within this
# window. After downtime the master may still hold hours-old positions (the
# reconciler would otherwise re-enter the follower at today's drifted price),
# or a stale fill event may sit queued in Redis across the outage and replay
# hours later. Either way an entry this old is NOT copied — a late entry at a
# moved price is worse than sitting the trade out. Exits/closes are NEVER gated
# on age (a late close still matters). (Prathav, 2026-07-29)
FRESH_ENTRY_SEC = float(os.getenv("FRESH_ENTRY_SEC", "180"))  # 3 minutes

# A follower may briefly hold MORE than its target while a mirrored close is
# still working (order in flight, escalation pending). Only trim over-exposure
# that has survived this long since the master's last fill on the symbol, so we
# never race a close that's about to land.
# 45s when a mirrored close could take 13-21s to reach the exchange. Measured
# 2026-09-02 over 6224 mirrors: p50 0.02s, p90 0.05s, p99 0.41s, max 1.89s, and
# fills land 1-2s behind the master. 10s is still ~5x the worst observed.
TRIM_SETTLE_SEC = float(os.getenv("TRIM_SETTLE_SEC", "10"))

# When the master is FLAT, the follower still holds, and we CAN'T tell how the
# master exited (`_classify_master_exit` -> "unknown", e.g. the master's close
# has already rolled out of the recent order-history window — common for a grid
# trader), we normally leave the follower alone and retry. That deferral is
# unbounded, which is how an orphan can sit forever. Escape hatch: once the
# master's last fill on that symbol is older than this, a follower's own jittered
# stop was never going to fire alongside it either — so treat it as an orphan and
# close. Generous vs FRESH_ENTRY_SEC because a real SL/TP mirror fires in seconds.
STALE_ORPHAN_SEC = float(os.getenv("STALE_ORPHAN_SEC", "60"))  # 1 minute (desk call 2026-09-01)

# How long to let our own fills reflect in the follower's position before
# confirming what a completed master order actually copied. Our fills land 1-2s
# behind (measured 2026-09-02), so 3s is enough without delaying a real fix.
ORDER_CONFIRM_SETTLE_SEC = float(os.getenv("ORDER_CONFIRM_SETTLE_SEC", "3"))
# How long a discrepancy may stand before a human is told. The reconcile pass
# is 10s and needs two passes to confirm, so a correction normally lands inside
# ~20-30s; 60 gives it a comfortable margin before crying wolf, and still beats
# the hours it took a person to notice on 2026-11-19.
STUCK_AFTER_SEC = float(os.getenv("STUCK_AFTER_SEC", "60"))

# When to SAY a discrepancy exists, as opposed to when to give up on it.
#
# Desk call 2026-11-20: if master and follower do not match, say so, and say so
# again when it is fixed. The engine used to speak only after STUCK_AFTER_SEC,
# so anything it corrected itself within half a minute was never mentioned —
# which left a client watching legs sit off-ratio with no way to tell a
# deliberate hold from a broken copier.
#
# NOT on the first sighting. A book read mid-flight looks wrong for one pass and
# then is not, and a false alarm teaches people to ignore the channel. One pass
# interval (10s) later is the same moment the engine itself becomes willing to
# act, so it is as early as the engine can honestly be sure.
MISMATCH_ALERT_AFTER_SEC = float(os.getenv("MISMATCH_ALERT_AFTER_SEC", "8"))

# How long the LIVE mirror gets before the 30s sweep is allowed to call it a
# failure. The sweep fills gaps and says so, which is right — but it cannot
# tell "the follower never got this" from "the follower is getting it right
# now", and it runs on its own clock:
#
#   2026-12-01 00:29:50.677  master places his resting exit   (live event)
#   2026-12-01 00:29:50.766  the sweep runs — 89ms later
#   2026-12-01 00:29:52.228  the copy is placed, once, correctly
#
# JD algo3 was told "the live copy never reached the exchange". It had; it was
# still in flight. Four of these went out in the week to 2026-12-01, on the one
# alert that is supposed to mean the live path is broken.
#
# Ten seconds is about three times the worst live latency actually observed
# (0.03-1s typical, 3.65s worst on 2026-11-30 under double the usual order
# rate). Under it the gap is still filled instantly — only the ALARM is held,
# and the placement is logged either way. The cost is honest and worth saying:
# a live copy that truly fails and is repaired by the sweep inside ten seconds
# now shows up in the log rather than on the phone.
RECONCILE_ALERT_MIN_AGE_SEC = float(os.getenv("RECONCILE_ALERT_MIN_AGE_SEC", "10"))

# How many times we will place the same mirror, and watch it disappear without
# filling, before stopping and saying so. Two retries is enough to ride out a
# genuine transient; a third identical disappearance is a condition at the
# exchange that re-placing will not fix.
VANISH_GIVE_UP = int(os.getenv("VANISH_GIVE_UP", "3"))

# Internal reconcile kind -> the words a human reads.
_MISMATCH_KIND = {
    "open": "missing",    # follower has no leg at all
    "close": "extra",     # follower holds a leg the master does not
    "trim": "size",       # right side, too much
    "topup": "size",      # right side, too little
}


# Deadband before the reconciler will resize a follower that is on the correct
# side. The target is derived from a LIVE balance ratio (auto_ratio divides the
# follower's balance by the master's), so it drifts continuously as both accounts
# mark to market: a 3050-lot master leg sat exactly on the 30/31 boundary and the
# target flipped between the two. Acting on that 1-lot difference produced a
# trim-then-top-up churn loop, paying spread and fees on every oscillation
# (observed live 2026-07-30, trimmed P-BTC-60000 and P-BTC-60500 by 1 each).
#
# Same threshold position_monitor already uses to decide a mismatch is worth
# alerting on, so the alert and the correction now agree on what "out of sync"
# means. A real miss (a whole missing leg, or half a position) clears this
# comfortably; ratio noise never does.
RECON_SIZE_TOLERANCE_PCT = float(os.getenv("RECON_SIZE_TOLERANCE_PCT", "5"))

# An order event older than this is re-checked against the exchange before being
# mirrored: by the time a delayed event is processed the master's order may already
# have filled or been cancelled, and mirroring a resting order for one that is no
# longer resting duplicates the leg. Deliberately above normal processing latency
# (sub-second, p95 ~8s) so the hot path never pays the extra call.
STALE_EVENT_RECHECK_SEC = float(os.getenv("STALE_EVENT_RECHECK_SEC", "3"))


def _size_deadband(target: float) -> float:
    """Minimum |held - target| worth acting on: at least 1 lot, and at least
    RECON_SIZE_TOLERANCE_PCT of the target."""
    return max(1.0, abs(float(target)) * RECON_SIZE_TOLERANCE_PCT / 100.0)


def _parse_epoch(v):
    """Best-effort convert a Delta timestamp to epoch SECONDS (UTC). Accepts an
    ISO-8601 string like '2026-07-28T12:00:01.174513Z' or an epoch in s/ms/µs.
    Returns None if it can't be parsed."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        n = float(v)
    elif isinstance(v, str) and v.strip().isdigit():
        n = float(v.strip())
    else:
        try:
            return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except Exception:
            return None
    # normalise ms / µs epochs down to seconds
    if n > 1e14:
        n /= 1e6
    elif n > 1e11:
        n /= 1e3
    return n


class CopyEngine:
    def __init__(self, db_client, redis_client, socket_mgr, connection_mgr) -> None:
        self.db = db_client
        self.redis = redis_client
        self.socket_manager = socket_mgr
        self.connection_manager = connection_mgr
        self.risk_engine = RiskEngine()
        # Short-lived cache of master position sizes {symbol: (size, ts)} so a
        # burst of protective cancels doesn't fire a get_positions REST call each.
        self._master_pos_cache: dict = {}
        self._master_signed_cache: dict = {}  # {(master_id, symbol): (signed, ts)}
        # {master_order_id: unfilled lots} from the last time we asked the
        # exchange about one order (_master_order_settled step 3) — so a part-
        # filled order missing from a lagging book is sized by what still rests.
        self._master_unfilled_hint: dict = {}
        self._MASTER_POS_TTL = 3.0  # seconds
        # {symbol: ([(order_id, size)], ts)} — the master's resting reduce-only
        # limits per symbol. A laddered exit arrives as a burst (the three rungs on
        # P-BTC-76800-260826 landed inside one second), so all rungs must be
        # allocated off ONE snapshot: a per-rung refetch would let the view shift
        # mid-ladder and the allocation disagree with itself. See _master_resting_exits.
        self._master_exits_cache: dict = {}
        self._MASTER_EXITS_TTL = 3.0  # seconds
        # {(account_id, symbol): (size, ts)} — the follower's own held size. Entry
        # ladder sizing needs it per rung, and get_positions is a REST round-trip:
        # uncached, a 3-rung burst paid three of them on the hot path.
        self._follower_pos_cache: dict = {}
        self._FOLLOWER_POS_TTL = 3.0  # seconds
        # Protective orders seen as "orphan" (master no longer has them) in the
        # PREVIOUS sync sweep. We only cancel a follower's SL/TP after it's been an
        # orphan for two consecutive sweeps, so a master bracket edit
        # (cancel-and-replace, momentarily no stop) can't cause a wrong cancel.
        # KEYED PER MASTER, for the reason given on _recon_open_prev above:
        # the protection sweep also runs once per master against this shared
        # engine, so a single set here let each master's pass wipe the other's
        # pending confirmation and nothing was ever confirmed twice.
        #
        # This one is worse than the reconcile case it mirrors. _prot_missing
        # gates PLACING protection a follower lacks, so a follower with no
        # stop-loss could never get one while two masters were active — a live
        # position left unprotected, not merely an unmade adjustment.
        # {master_id: set}
        self._prot_orphans_prev: dict = {}
        # Debounce for the 10s position reconciler's OPEN action, per
        # (follower_id, symbol): don't re-fire a recovery open within this window
        # (avoids spamming a margin-rejected open every cycle, and gives a fill
        # time to reflect before we'd consider re-opening).
        self._recon_open_ts: dict = {}
        # Was 30s so a margin-rejected open was not spammed and a fill had time to
        # reflect in get_positions. A fill now reflects in 1-2s (see
        # TRIM_SETTLE_SEC), so 30s only delayed a real recovery.
        self._RECON_OPEN_DEBOUNCE = 10.0  # seconds
        self._slot_cache: dict = {}   # owner_id -> (fetched_at, offset, ordered follower ids)
        # A mismatch must persist across TWO consecutive 10s reconcile passes
        # before we act — so a transient race (a just-filled mirror whose position
        # hasn't shown in get_positions yet) can never trigger a duplicate.
        # KEYED PER MASTER. These hold the previous pass's candidates so the
        # next pass can confirm them before acting. The reconcile loop runs once
        # per master against a SHARED engine, so a single set here meant each
        # master's pass overwrote the other's pending confirmations: JD algo4's
        # pass would record a trim candidate, Dhwani's pass moments later would
        # find nothing and wipe it, and the next JD algo4 pass would start over.
        #
        # Nothing was ever confirmed, so nothing was ever acted on. Observed
        # live 2026-11-19 04:10:52 — a follower sat 2,750 lots over-exposed
        # while the reconciler logged "confirming next pass before trimming"
        # thirteen times across 2m07s and never trimmed. It worked for months
        # because there was only ever one active master; it broke the moment a
        # second came online (2026-11-18 13:53).
        #
        # {master_id: set/dict of that master's candidates}
        self._recon_open_prev: dict = {}
        self._recon_close_prev: dict = {}
        # Same two-pass confirmation for a TRIM (follower on the correct side but
        # holding more than its share of the master's remaining position — i.e. a
        # partial exit that never got copied). Keyed on the excess too, so a size
        # that's still moving restarts the confirmation instead of acting mid-flight.
        self._recon_trim_prev: dict = {}
        # Same, for a TOP-UP (follower on the correct side but holding LESS than its
        # share — a partially-missed entry). Adds exposure, so it gets the same
        # two-pass confirmation, the open debounce, and a price-drift guard.
        self._recon_topup_prev: dict = {}
        # {symbol: abs master size seen last pass} and {symbol: ts until which the
        # master counts as REDUCING on that symbol. While a master is unwinding, a
        # follower must never be adding — see the top-up branch.
        # {symbol: largest master size held on this leg} — mirrored from Redis so it
        # survives a reload (see ledger.bump_peak). While the master sits BELOW its
        # peak it is net-reduced on that leg and a follower must not be topped up
        # into it, however long ago the last sell was.
        #
        # This replaced a 15-minute "master recently reduced" timer, which was both
        # unsafe and over-eager: it expired 45s before a top-up bought back into an
        # unwind still in progress (2026-08-03 04:42, P-BTC-62600-030826, master
        # 480 -> 280), and it also blocked legitimate top-ups for 15 minutes after
        # any small wobble even when the master was back at full size. The peak has
        # no expiry to run out and no false positives at full size.
        # When each unresolved discrepancy was FIRST seen, so one that outlives
        # the reconciler's normal correction time can be escalated to a human
        # instead of being re-detected in silence every ten seconds.
        # {(master_id, kind, follower_id, symbol): first_seen_ts}
        self._recon_stuck_since: dict = {}
        # {(mkey, kind, follower_id, sym): account name} for the legs we have
        # ALERTED on. Kept so that when the discrepancy settles we can clear its
        # throttle — without it, a leg that goes wrong, is fixed, and goes wrong
        # again an hour later stays silent for a week.
        self._recon_alert_names: dict = {}
        self._master_size_peak: dict = {}
        # (follower_id, symbol, stop_order_type) seen as MISSING protection in the
        # previous sweep. Protection is only ADDED after two consecutive sightings,
        # so a partial order read can never cause a duplicate stop.
        self._prot_missing_prev: dict = {}   # {master_id: set}
        # {account_id: (set_of_resting_order_ids, ts)} — see _order_is_live. Short
        # TTL: this only shortcuts the "yes, still live" answer, never "gone".
        self._open_orders_cache: dict = {}
        # {account_id: ([order dicts], ts)} — the same listing the id cache is
        # built from, kept whole so a cover check costs no extra REST call.
        self._open_orders_raw: dict = {}
        self._OPEN_ORDERS_TTL = 3.0  # seconds
        # {(master_id, api_key): DeltaClient} — reused so the hot master helpers
        # don't pay a TLS handshake per call. See _get_master_client.
        self._master_clients: dict = {}
        # How the master most recently CLOSED each symbol ("sl_tp" | "manual"),
        # cached so the 10s reconcile loop doesn't re-pull order history every
        # pass while it waits for a follower's own stop to (or fail to) hit.
        # {master_id: last balance that read above zero}. PER MASTER, not one
        # value for the engine: the fallback below sizes with it, so a shared
        # slot hands one desk's balance to another's ratio. Same family as the
        # five symbol-keyed caches fixed on 2026-11-19, missed in that pass.
        self._last_master_balance: dict = {}   # see _master_balance_or_last
        self._master_exit_cache: dict = {}  # {(master_id, symbol): (reason, ts)}
        self._MASTER_EXIT_TTL = 20.0  # seconds

    def _record_skipped_copy(self, trade_uuid, follower: dict, reason: str, requested=None) -> None:
        """Write a 'skipped' trade_copies row for a follower we deliberately did
        NOT send an order to.

        Without this the trade history shows the master trade with ZERO follower
        legs, which reads identically to "the copy engine never ran" — 30 of the
        53 trades on record are in that state. A deliberate skip is a legitimate
        outcome and belongs in the history next to the fills, so the page can be
        reconciled against the exchange instead of leaving gaps to guess at."""
        row = {
            "trade_id": trade_uuid,
            "account_id": follower["id"],
            "status": "skipped",
            "quantity": 0,
            "requested_quantity": requested,
            "failure_reason": reason,
            "owner_id": follower.get("owner_id"),
        }
        try:
            self.db.table("trade_copies").insert(row).execute()
        except Exception as e:
            # requested_quantity arrives with 003_partial_fill_accounting.sql —
            # still record the skip on a pre-migration database, just without it.
            try:
                self.db.table("trade_copies").insert(
                    {k: v for k, v in row.items() if k != "requested_quantity"}
                ).execute()
            except Exception:
                logger.warning(f"Could not record skipped copy for {follower.get('name')}: {e}")

    def _mark_recovered_in_ledger(self, account_id, symbol: str, qty: int, note: str) -> None:
        """Best-effort: the live copy of this leg was recorded 'failed', but the
        position reconciler has now opened it, so the follower IS matched to the
        master. Flip the most recent failed copy for this account+symbol to
        'filled' with a note, so the trade history and the dashboard stop
        counting a leg that WAS recovered as an outright failure.

        Without this the live copy's failed row stays 'failed' forever even though
        the reconciler fixed the position seconds later — the one case where the
        book is correct but the record says it isn't (2026-12-03: three ITM shorts
        showed 'failed' on the dashboard while the followers held them in full).

        Reporting only. Wrapped so a ledger hiccup can NEVER disturb the recovery
        that just succeeded on the exchange."""
        try:
            # symbol lives on trades, not trade_copies, so find this symbol's
            # recent trades first, then the follower's failed copy of one of them.
            from datetime import timezone
            since = datetime.fromtimestamp(time.time() - 6 * 3600, tz=timezone.utc).isoformat()
            trades = (self.db.table("trades").select("id")
                      .eq("symbol", symbol).gte("created_at", since)
                      .order("created_at", desc=True).limit(20).execute().data) or []
            tids = [t["id"] for t in trades]
            if not tids:
                return
            copies = (self.db.table("trade_copies").select("id")
                      .eq("account_id", account_id).eq("status", "failed")
                      .in_("trade_id", tids)
                      .order("created_at", desc=True).limit(1).execute().data) or []
            if not copies:
                return  # nothing recorded as failed to correct (e.g. a WS-dropped
                        # entry that never produced a copy row) — leave it
            cid = copies[0]["id"]
            self.db.table("trade_copies").update({
                "status": "filled",
                "quantity": int(qty),
                "failure_reason": f"recovered by reconciler — {note}",
            }).eq("id", cid).execute()
            logger.info(
                f"ledger: marked failed copy {cid} ({symbol}) as recovered "
                f"({int(qty)} lots) — reconciler opened the leg"
            )
        except Exception as e:
            logger.warning(f"ledger: could not mark {symbol} recovered for {account_id}: {e}")

    def _claim_master_fill(self, master_trade_id, filled_so_far: float, trade_data: dict):
        """Record a master market fill, or claim the part of it not yet copied.

        `filled_so_far` is how much of the master's order has filled in total
        (TradeListener._filled_so_far); trades.quantity is how much of it has
        been copied. A market order can fill in PIECES, one event per piece under
        the same order id, so an existing row is not by itself a duplicate — only
        the part already copied is.

        2026-11-22, C-BTC-62800 order 1704167399 (3000 lots) filled 1 then 2999.
        The guard here used to return on any existing row, so the 2999 were
        dropped: the follower sat on 1 lot until the reconciler topped it up ~30s
        later, and the desk got five Telegram messages for one trade.

        Returns (trade_row, copied_before), or None when there is nothing new to
        copy or the row could not be read or written.
        """
        for _attempt in range(2):
            try:
                existing = (self.db.table("trades").select("*")
                            .eq("master_trade_id", master_trade_id).execute())
            except Exception as e:
                logger.error(f"Failed to read master trade {master_trade_id}: {e}")
                return None

            if not existing.data:
                try:
                    res = self.db.table("trades").insert(trade_data).execute()
                except Exception as e:
                    # Usually the UNIQUE(master_trade_id) constraint: another
                    # piece of this order recorded it a moment ago. Read it back
                    # and claim against that row instead of dropping this piece.
                    logger.info(f"Insert of master trade {master_trade_id} lost a race ({e}) — re-reading")
                    continue
                if not res.data:
                    logger.error(f"Failed to insert master trade {master_trade_id} into DB.")
                    return None
                return res.data[0], 0.0

            row = existing.data[0]
            copied_before = float(row.get("quantity") or 0)
            if filled_so_far <= copied_before:
                logger.warning(
                    f"Master trade {master_trade_id} already exists in DB "
                    f"({copied_before:g} copied, event says {filled_so_far:g} filled) — skipping."
                )
                return None
            # Conditional on quantity still being what was read, so when two
            # pieces race only one of them copies the difference.
            try:
                claim = (self.db.table("trades").update({"quantity": filled_so_far})
                         .eq("id", row["id"]).eq("quantity", copied_before).execute())
            except Exception as e:
                logger.error(f"Failed to claim further fill of {master_trade_id}: {e}")
                return None
            if not claim.data:
                continue  # another piece moved it first; re-read and compare again
            logger.info(
                f"Master order {master_trade_id} filled further: {copied_before:g} -> "
                f"{filled_so_far:g} — copying the remaining {filled_so_far - copied_before:g}"
            )
            return row, copied_before

        logger.error(f"Could not record or claim master trade {master_trade_id} — skipping.")
        return None

    async def process_fill(self, event_dict: dict) -> None:
        """
        Process a master fill event:
        1. Save master trade to trades table
        2. Fetch active followers
        3. Execute orders on followers in parallel
        4. Update master trade status
        5. Emit Socket.IO update
        """
        master_trade_id = event_dict.get("master_trade_id")
        symbol = event_dict.get("symbol")
        side = event_dict.get("side")
        quantity = float(event_dict.get("quantity", 0))
        entry_price = float(event_dict.get("entry_price", 0))
        trade_type = event_dict.get("trade_type", "entry")
        raw_payload = event_dict.get("raw_payload")
        owner_id = event_dict.get("owner_id")
        ts_detected = event_dict.get("ts")
        _t0 = time.time()
        if ts_detected:
            logger.info(f"[LATENCY] {symbol}: {(_t0 - ts_detected):.2f}s from master-fill detection to dispatch start")

        logger.info(f"Processing master fill: {side.upper()} {quantity} {symbol} @ {entry_price} (ID: {master_trade_id})")

        # Stale-ENTRY guard: after downtime a fill event can sit queued in Redis
        # across the outage and replay hours later. Re-entering at a price that
        # has since drifted is worse than skipping, so drop entries older than
        # FRESH_ENTRY_SEC. Exits are always processed — a late close still matters.
        if trade_type == "entry" and ts_detected:
            age = _t0 - float(ts_detected)
            if age > FRESH_ENTRY_SEC:
                logger.warning(
                    f"Skipping STALE entry {side.upper()} {quantity} {symbol} — detected "
                    f"{age:.0f}s ago (> {FRESH_ENTRY_SEC:.0f}s). Not copying a late entry."
                )
                return

        # 1. Save master trade to Supabase — or, for a further piece of an order
        # already recorded, claim just the part not yet copied.
        claimed = self._claim_master_fill(master_trade_id, quantity, {
            "master_trade_id": master_trade_id,
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
            "entry_price": entry_price,
            "trade_type": trade_type,
            "status": "processing",
            "raw_payload": raw_payload,
            "owner_id": owner_id,
        })
        if claimed is None:
            return
        trade_record, copied_before = claimed
        trade_uuid = trade_record["id"]
        # Lots this event adds to what has already been copied for the order.
        fill_qty = quantity - copied_before

        # 2. Get active follower accounts (scoped to the master's owner)
        # One read for the followers AND the master (whose balance the ratio needs
        # a few lines below) — see _read_accounts for why the round trip matters.
        # Which MASTER fired this. Events carry it now because owner_id alone
        # no longer identifies a group — one owner may run several.
        _master_acct_id = (event_dict or {}).get("master_account_id")
        accounts = await self._read_accounts(owner_id)
        if accounts is None:
            self.db.table("trades").update({"status": "failed"}).eq("id", trade_uuid).execute()
            return
        # Scoped to the MASTER that fired this event, not merely its owner: one
        # owner may run several groups, and owner-scoping would copy this
        # master's fills into the other groups' followers.
        master_row, followers, master_balance = self._split_accounts(
            accounts, master_id=_master_acct_id)
        master_balance = self._master_balance_or_last(master_balance, master_row)

        if not followers:
            # A MASTER FILL THAT REACHED NOBODY. This used to log at INFO and mark
            # the trade "copied" — recording a successful copy of something that
            # was never copied, and telling no one.
            #
            # 2026-11-11: both accounts were transferred to a new owner while the
            # engine was running, so the owner-scoped follower lookup came back
            # empty. The master closed C-BTC-74000 and C-BTC-75000 at 03:11:54 and
            # 03:11:58; this branch ran twice, said nothing, and the follower sat
            # holding both positions — with its TP/SL already cancelled — until
            # the reconciler caught it 4.5 minutes later. The only Telegram
            # messages sent all incident were the reconciler's own, AFTER the
            # fact.
            #
            # Nothing being copied is the most serious thing that can happen here,
            # so it is an ERROR, it alerts, and the trade is NOT recorded as
            # copied. Deduped per owner: a deliberately paused desk should say so
            # once, not once per fill.
            logger.error(
                "No active follower accounts found — %s %s %s was NOT copied to anyone.",
                side, fill_qty, symbol,
            )
            asyncio.create_task(tg.notify_fail(
                "all followers", symbol, side, fill_qty,
                "no active follower account was found — this trade was NOT copied",
                # Per MASTER, not per owner: one owner can run several, and an
                # owner-wide key means the second master's "nobody is copying
                # me" is swallowed for a week by the first one's.
                key=f"nofollower:{owner_id or '-'}:{(master_row or {}).get('id') or '-'}",
            ))
            self.db.table("trades").update({"status": "failed"}).eq("id", trade_uuid).execute()
            
            # Emit completed trade with no copies
            await self.socket_manager.emit_trade_copy({
                "id": trade_uuid,
                "master_trade_id": master_trade_id,
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "entry_price": entry_price,
                "trade_type": trade_type,
                "status": "copied",
                "created_at": trade_record.get("created_at"),
                "copies": []
            })
            return

        # 3. Create execution tasks for each follower.
        # master_balance came from the same read as the followers above. A master
        # that is missing leaves it 0.0, exactly as a failed or empty master query
        # used to.
        if not master_row:
            logger.error("No master account found for ratio calculation.")

        # Opens: floor (never over-expose).
        # Closes: rebalance each follower to floor(master_remaining × ratio) —
        # i.e. close only the difference between what the follower holds and what
        # it *should* hold given the master's REMAINING position. This prevents a
        # small master trim of a large position from wiping a small follower
        # (the old ceil(master_close × ratio) rounded every tiny trim up to a
        # full follower lot).
        is_exit = trade_type in ("exit", "sl")

        master_remaining = None
        master_signed_now = None
        if not is_exit:
            # Decide open vs close from the master's post-fill position. If this
            # fill (not flagged reduce_only) leaves the master NOT on the side this
            # order would open (buy=>long / sell=>short), it actually REDUCED/closed
            # the master's position -> reclassify as EXIT. This makes a MANUAL
            # master close propagate to followers immediately, instead of the
            # follower only exiting ~20s later via its own jittered stop.
            master_signed_now = await self._master_position_signed(master_row, symbol, fresh=True)
            sl = (side or "").lower()
            opens = master_signed_now is not None and (
                (sl == "buy" and master_signed_now > 0) or (sl == "sell" and master_signed_now < 0)
            )
            if master_signed_now is not None and not opens:
                is_exit = True
                trade_type = "exit"  # so the follower order is reduce-only
                logger.info(
                    f"Reclassified {symbol} {side} as EXIT (master now {master_signed_now:+.0f}) — "
                    f"unflagged close, mirroring follower close immediately"
                )
        # AN EXIT FILLING IN PIECES IS SIZED BY THE PIECE, LIKE AN ENTRY.
        #
        # A whole exit closes each follower to its share of what the master
        # still holds (held - target). Applied to every PIECE of an order, that
        # repeats the whole exit once per piece. 2026-11-24 11:09 IST,
        # C-BTC-62600: the master sold 200 of 500 in one order that filled in
        # three pieces (2, 111, 200). The pieces ran at the same time — the
        # first copy took ~9s and the leg lock gives up after 5s — so each read
        # the follower at 503 and each sold 503 - 302 = 201: the follower sold
        # everything, and the reconciler bought 301 back 30s later.
        #
        # So a piece sells only ITS share — share(filled so far) minus
        # share(already copied), claimed exactly as entries are — and never
        # takes the follower below its share of the master's remaining
        # position. Pieces then add up to the whole exit whether they arrive
        # together, slowly, twice or out of order. An exit that fills in one go
        # keeps the old held - target sizing, which also corrects any drift.
        exit_in_pieces = False
        last_piece = True
        if is_exit:
            try:
                _unf = (raw_payload or {}).get("unfilled_size")
                last_piece = not (_unf is not None and float(_unf) > 0)
            except (TypeError, ValueError):
                last_piece = True
            exit_in_pieces = bool(copied_before) or not last_piece
            # Fresh for pieces: they arrive milliseconds apart, and the ~3s
            # cached size can predate the very fill being copied.
            master_remaining = await self._master_position_size(
                master_row, symbol, fresh=exit_in_pieces)

        # Order-ID ledger: record the MASTER order before dispatching anything, so
        # a crash mid-dispatch still leaves an entry with no follower legs (i.e.
        # visibly unmirrored) instead of no trace at all.
        await ledger.record_master_order(
            self.redis, master_trade_id, symbol=symbol, side=side, size=quantity,
            price=entry_price, kind="exit" if is_exit else "entry",
            owner_id=owner_id, source="fill", ts=ts_detected,
        )

        tasks = []
        # Which follower each task belongs to, so a task that raises can
        # still be reported against the right account below.
        task_for: list = []
        for follower in followers:
            # ONE FOLLOWER, ONE FATE. This loop sizes and decides for each
            # follower in turn and had no guard of its own: a single follower
            # raising anywhere in these ~145 lines abandoned the loop, so every
            # follower AFTER it was never even considered for this master fill.
            # Not a crash -- main.py logs it -- but that trade reaches some
            # followers and not others, nothing alerts, and the only trace is a
            # "missing" leg in the next day's report.
            #
            # It never showed while a master had one follower. Pratik's desk has
            # had two since 2026-11-26, and DB row order is not guaranteed, so
            # either one can be the one that is skipped.
            #
            # This is the same isolation the reconcile sweep was given on
            # 2026-11-20 after its close/trim pass aborted a whole master's
            # pass; the live mirror never got it.
            try:
                # Inject master balance context
                follower["master_balance"] = master_balance

                client = self.connection_manager.get_client(follower["id"])
                if not client:
                    try:
                        client = await self.connection_manager.connect_account(follower)
                    except Exception as e:
                        logger.error(f"Failed to connect client for follower {follower['name']}: {e}")
                        self.db.table("trade_copies").insert({
                            "trade_id": trade_uuid,
                            "account_id": follower["id"],
                            "status": "failed",
                            "quantity": 0,
                            "failure_reason": f"Connection error: {e}",
                            "owner_id": follower.get("owner_id"),
                        }).execute()
                        await ledger.record_follower_leg(
                            self.redis, master_trade_id, follower["id"],
                            status="failed", reason=f"connection error: {e}",
                        )
                        continue
                if not client:
                    continue

                if is_exit:
                    if master_remaining is None:
                        # Couldn't read the master's remaining size — fall back to a
                        # proportional close rather than skipping the exit entirely.
                        follower_qty = self.risk_engine.calculate_follower_quantity(fill_qty, entry_price, follower, round_up=True)
                    elif exit_in_pieces:
                        # This piece's share (floor: pieces never add up to more
                        # than the share of the whole), never past the follower's
                        # share of what the master still holds.
                        piece = (
                            self.risk_engine.calculate_follower_quantity(quantity, entry_price, follower, round_up=False, min_one=False)
                            - self.risk_engine.calculate_follower_quantity(copied_before, entry_price, follower, round_up=False, min_one=False)
                        )
                        target = self.risk_engine.calculate_follower_quantity(master_remaining, entry_price, follower, round_up=True, min_one=False)
                        current = await self._position_size(client, symbol)
                        room = int(current) - int(target)
                        # The master is flat and this is the order's last piece:
                        # close what is left, so rounding cannot strand a lot.
                        follower_qty = room if (int(target) == 0 and last_piece) else min(int(piece), room)
                        if follower_qty < 1:
                            logger.info(
                                f"Exit piece {copied_before:g} -> {quantity:g} of {master_trade_id}: "
                                f"nothing for {follower['name']} on {symbol} (holds {current:.0f}, "
                                f"target {int(target)}, piece share {int(piece)})"
                            )
                            skip_reason = f"already at its share {int(target)} (holds {current:.0f})"
                            await ledger.record_follower_leg(
                                self.redis, master_trade_id, follower["id"], status="skipped",
                                reason=skip_reason,
                            )
                            self._record_skipped_copy(trade_uuid, follower, skip_reason, requested=int(target))
                            continue
                        logger.info(
                            f"Exit piece {copied_before:g} -> {quantity:g} of {master_trade_id}: "
                            f"{follower['name']} sells {follower_qty} on {symbol} (piece share "
                            f"{int(piece)}, holds {current:.0f}, target {int(target)})"
                        )
                    else:
                        # round_up=True (min_one=False): one definition of the follower's
                        # target across every path — live close, mirrored close,
                        # escalation, reconciler trim/top-up and the post-cancel settle.
                        # Mixing ceil and floor made two of them close a lot each off the
                        # same 1-lot difference.
                        target = self.risk_engine.calculate_follower_quantity(master_remaining, entry_price, follower, round_up=True, min_one=False)
                        current = await self._position_size(client, symbol)
                        follower_qty = int(current) - int(target)
                        if follower_qty < _size_deadband(target):
                            logger.info(
                                f"No close needed for {follower['name']} on {symbol}: holds {current:.0f}, "
                                f"target {int(target)} (master left {master_remaining:.0f})"
                            )
                            skip_reason = f"already at target {int(target)} (holds {current:.0f})"
                            await ledger.record_follower_leg(
                                self.redis, master_trade_id, follower["id"], status="skipped",
                                reason=skip_reason,
                            )
                            self._record_skipped_copy(trade_uuid, follower, skip_reason, requested=int(target))
                            continue
                else:
                    # Only open if the master genuinely holds a same-side position.
                    # If the master is flat/opposite, this "entry" was really a close
                    # that wasn't flagged reduce_only — don't open on the follower.
                    same_side = master_signed_now is not None and (
                        (side.lower() == "buy" and master_signed_now > 0)
                        or (side.lower() == "sell" and master_signed_now < 0)
                    )
                    if master_signed_now is not None and not same_side:
                        logger.info(
                            f"Skipping follower OPEN for {follower['name']} {symbol} {side}: "
                            f"master holds {master_signed_now:+.0f} — not a genuine open (likely an unflagged close)."
                        )
                        skip_reason = f"not a genuine open (master holds {master_signed_now:+.0f})"
                        await ledger.record_follower_leg(
                            self.redis, master_trade_id, follower["id"], status="skipped",
                            reason=skip_reason,
                        )
                        self._record_skipped_copy(trade_uuid, follower, skip_reason)
                        continue
                    if not copied_before:
                        follower_qty = self.risk_engine.calculate_follower_quantity(quantity, entry_price, follower, round_up=True)
                    else:
                        # A further piece of an order already partly copied. Copy
                        # the growth in the follower's share of the ORDER (so 1 +
                        # 2999 lands on exactly the share of 3000, not one lot over
                        # from rounding each piece up), and never past its share of
                        # the master's live POSITION — if the reconciler topped the
                        # follower up before this piece was processed, sending the
                        # piece as well would double it.
                        follower_qty = (
                            self.risk_engine.calculate_follower_quantity(quantity, entry_price, follower, round_up=True)
                            - self.risk_engine.calculate_follower_quantity(copied_before, entry_price, follower, round_up=True)
                        )
                        if master_signed_now is not None:
                            target = self.risk_engine.calculate_follower_quantity(
                                abs(master_signed_now), entry_price, follower, round_up=True, min_one=False)
                            held = await self._position_size(client, symbol)
                            follower_qty = min(follower_qty, int(target) - int(held))
                        if follower_qty <= 0:
                            logger.info(
                                f"Further fill of {master_trade_id} on {symbol}: {follower['name']} "
                                f"already holds its share — nothing to add"
                            )
                            skip_reason = "already at its share of the master's position"
                            await ledger.record_follower_leg(
                                self.redis, master_trade_id, follower["id"], status="skipped",
                                reason=skip_reason,
                            )
                            self._record_skipped_copy(trade_uuid, follower, skip_reason)
                            continue

                tasks.append(order_executor.execute(
                    client=client,
                    account=follower,
                    trade_id=trade_uuid,
                    symbol=symbol,
                    side=side,
                    quantity=follower_qty,
                    master_price=entry_price,
                    trade_type=trade_type
                ))
                task_for.append(follower)
            except Exception as _copy_err:
                # Say so, and record the leg as failed, so the reconciler picks
                # it up as a missing leg rather than the copy vanishing silently.
                logger.exception(
                    f"copy: sizing/dispatch failed for {follower.get('name')} on "
                    f"{symbol}: {_copy_err}"
                )
                try:
                    self.db.table("trade_copies").insert({
                        "trade_id": trade_uuid,
                        "account_id": follower.get("id"),
                        "status": "failed",
                        "quantity": 0,
                        "failure_reason": f"copy crashed: {type(_copy_err).__name__}: {_copy_err}",
                        "owner_id": follower.get("owner_id"),
                    }).execute()
                except Exception:
                    pass
                try:
                    await ledger.record_follower_leg(
                        self.redis, master_trade_id, follower.get("id"),
                        status="failed",
                        reason=f"copy crashed: {type(_copy_err).__name__}: {_copy_err}",
                    )
                except Exception:
                    pass
                asyncio.create_task(tg.notify_fail(
                    follower.get("name"), symbol, side, None,
                    f"the copy itself crashed ({type(_copy_err).__name__}: "
                    f"{_copy_err}) — this follower did NOT get this trade",
                    key=f"copyerr:{follower.get('id')}:{symbol}",
                    window=tg.ONCE_WINDOW,
                ))
                continue

        # 4. Gather results in parallel
        results = []
        if tasks:
            # return_exceptions, for the same reason the loop above now has a
            # guard. order_executor.execute returns a result dict on the failures
            # it KNOWS about, but it is ~310 lines and an unexpected raise escapes
            # it — and a bare gather() re-raises the first of those, throwing away
            # every other follower's result. The orders themselves had already
            # been placed; what was lost was their ledger entries, their
            # trade_copies rows and their Telegram notifications. One follower's
            # crash made its siblings' copies INVISIBLE rather than wrong, which
            # is harder to notice and sends the reconciler chasing legs that
            # already exist.
            results = await asyncio.gather(*tasks, return_exceptions=True)
            _clean = []
            for _fol, _res in zip(task_for, results):
                if isinstance(_res, Exception):
                    logger.exception(
                        f"copy: executor raised for {_fol.get('name')} on {symbol}: {_res}",
                        exc_info=_res,
                    )
                    _clean.append({
                        "account_id": _fol.get("id"),
                        "account_name": _fol.get("name"),
                        "status": "failed",
                        "failure_reason": (f"the copy itself crashed "
                                           f"({type(_res).__name__}: {_res})"),
                    })
                elif isinstance(_res, BaseException):
                    raise _res          # CancelledError and friends: never swallow
                else:
                    _clean.append(_res)
            results = _clean
        if ts_detected:
            logger.info(f"[LATENCY] {symbol}: {(time.time() - ts_detected):.2f}s end-to-end (detection → followers executed)")

        # 4b. Telegram notifications — one clean message per follower outcome.
        #     Each outcome is also written to the order-ID ledger against this
        #     master order, so "did follower X get master order Y?" is answerable
        #     later without re-deriving it from positions. (The executor may place
        #     a limit AND a market remainder, so we record the status/qty rather
        #     than a single follower order id.)
        for r in results:
            acct = r.get("account_name") or "Follower"
            st = r.get("status")
            if r.get("account_id"):
                # A 'partial' leg DID execute, so the ledger records it as filled
                # (with the lots it got) rather than failed — it must not show up
                # as a missing follower, which would send the reconciler chasing a
                # leg that exists. The shortfall travels in `reason`.
                await ledger.record_follower_leg(
                    self.redis, master_trade_id, r["account_id"],
                    status="filled" if st in ("filled", "partial") else ("skipped" if st in ("skipped", "skipped_circuit_breaker") else "failed"),
                    qty=r.get("filled_quantity"),
                    reason=r.get("failure_reason"),
                )
            if st in ("filled", "partial"):
                # A successful mirror is deliberately NOT notified. It fired on
                # every copy, so Telegram became a running trade log — and a
                # channel that is mostly routine is one nobody reads closely
                # enough to catch the messages that matter. What goes out now is
                # failures, and RECONCILER CORRECTIONS (notify_correction), which
                # are the outward sign that the engine got something wrong.
                if st == "partial":
                    # Sent as a failure notification on purpose: an
                    # out-of-proportion follower is the thing the desk needs told
                    # about, and it is the only thing this branch reports now that
                    # successful mirrors are silent.
                    key = f"partial:{r.get('account_id')}:{symbol}:{side}:{'exit' if is_exit else 'entry'}"
                    asyncio.create_task(tg.notify_fail(
                        acct, symbol, side, None,
                        r.get("failure_reason") or "partial fill", key=key,
                    ))
            elif st == "failed":
                reason = r.get("failure_reason") or "order not filled"
                key = f"fail:{r.get('account_id')}:{symbol}:{side}:{'exit' if is_exit else 'entry'}"
                asyncio.create_task(tg.notify_fail(acct, symbol, side, None, reason, key=key))

        # 5. Determine final master trade status
        filled_count = sum(1 for r in results if r.get("status") == "filled")
        partial_count = sum(1 for r in results if r.get("status") == "partial")
        failed_count = sum(1 for r in results if r.get("status") == "failed")
        skipped_count = sum(1 for r in results if r.get("status") in ("skipped", "skipped_circuit_breaker"))

        final_status = "copied"
        if failed_count > 0:
            if filled_count or partial_count:
                final_status = "partial"
            else:
                final_status = "failed"
        elif partial_count > 0:
            # Every leg executed, but at least one is out of proportion with the
            # master. That is not a clean 'copied' — it used to report as one
            # because a short fill was indistinguishable from a full one here.
            final_status = "partial"
        elif filled_count == 0 and skipped_count > 0:
            final_status = "failed"

        try:
            self.db.table("trades").update({"status": final_status}).eq("id", trade_uuid).execute()
        except Exception as e:
            logger.error(f"Failed to update master trade status: {e}")

        # 6. Emit Socket.IO event with full results
        trade_event_payload = {
            "id": trade_uuid,
            "master_trade_id": master_trade_id,
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
            "entry_price": entry_price,
            "trade_type": trade_type,
            "status": final_status,
            "created_at": trade_record.get("created_at"),
            "copies": results
        }
        await self.socket_manager.emit_trade_copy(trade_event_payload)
        logger.info(f"Completed trade copy chain. Status: {final_status}. Fills: {filled_count}/{len(followers)}")

    # owner_id -> (fetched_at, offset, [follower_id, ...] ordered by created_at)
    #
    # One cached read serves both halves of the question: what offset did this
    # desk configure, and which side of the master does this follower sit on.
    # The SIDE has to be stable and has to differ between followers, so it is
    # the follower's position in its owner's list rather than a hash — a hash
    # would put both on the same side half the time, which is the stacking the
    # offset exists to prevent.
    _SLOT_TTL_SEC = 10.0

    async def _tp_sl_params(self, follower: dict, owner_id=None, master_id=None):
        """(offset, slot) for this follower's SL/TP trigger.

        offset is the MASTER's configured tp_sl_offset, or None to fall back to
        DEFAULT_TP_SL_OFFSET. slot is the follower's index among THIS master's
        active followers, oldest first, and it is the LADDER RUNG: follower 1
        sits one offset beyond the master, follower 2 two offsets beyond, so
        they stop out in order behind him rather than together.

        THE SLOT IS RETURNED EVEN WITH NO OFFSET SET. It used to return (None,
        0) in that case -- the offset and the slot are two different facts, and
        collapsing them meant a master who had configured nothing gave EVERY
        follower rung 0. The default offset then put all of them on the same
        price, which is the one thing the rung exists to prevent, and it
        happened precisely to the desks that had not been tuned. JD algo4 has
        no offset set to this day.
        """
        owner_id = owner_id or follower.get("owner_id")
        master_id = master_id or follower.get("master_id")
        fid = str(follower.get("id") or "")
        # Keyed by GROUP, not owner. The offset belongs to one master and the
        # slot decides which side of THAT master a follower sits on — mixing two
        # groups' followers into one ordering would put both of a master's
        # copies on the same side while spreading the other group's.
        cache_key = ("m", str(master_id)) if master_id else ("o", str(owner_id))
        try:
            cached = self._slot_cache.get(cache_key)
            if not cached or (time.time() - cached[0]) >= self._SLOT_TTL_SEC:
                q = self.db.table("accounts").select("id, is_master, status, tp_sl_offset, created_at, master_id")
                if owner_id:
                    q = q.eq("owner_id", owner_id)
                rows = q.order("created_at").execute().data or []
                if master_id:
                    master = next((r for r in rows if str(r.get("id")) == str(master_id)), None)
                    ids = [str(r["id"]) for r in rows
                           if not r.get("is_master") and r.get("status") == "active"
                           and str(r.get("master_id") or "") == str(master_id)]
                else:
                    master = next((r for r in rows if r.get("is_master")), None)
                    ids = [str(r["id"]) for r in rows
                           if not r.get("is_master") and r.get("status") == "active"]
                offset = (master or {}).get("tp_sl_offset")
                cached = (time.time(), offset, ids)
                self._slot_cache[cache_key] = cached
            _, offset, ids = cached
            # None stays None -- the CALLER decides what no configured offset
            # means (today: DEFAULT_TP_SL_OFFSET). The slot is answered either
            # way, because where a follower sits in the queue has nothing to do
            # with whether its master set a number.
            return (None if offset in (None, "") else offset), (
                ids.index(fid) if fid in ids else 0)
        except Exception as e:
            # Never let this stop an order going out. (None, 0) means the
            # caller uses DEFAULT_TP_SL_OFFSET at the first rung, which is one
            # offset beyond the master -- correct for a single follower, and for
            # several it only risks them sharing a price for as long as the
            # account table is unreadable. The older comment here said this fell
            # back to "the hash jitter"; _jitter_trigger has not been called by
            # anything since the 2026-11-24 desk call.
            logger.warning("tp_sl offset lookup failed for %s: %s", fid, e)
            return None, 0

    @staticmethod
    def _jitter_trigger(price, seed: str = "", offset=None, slot: int = 0):
        """Move an SL/TP trigger off the master's exact price.

        Followers must not all sit on the same stop price: a pack of identical
        stops fires in the same instant, which is a worse fill for every one of
        them and an obvious footprint in the book.

        Two ways of doing that:

        * ``offset`` set (the master's ``tp_sl_offset``) — the desk has said how
          far apart its copies should sit. Followers are placed either side of
          the master: ``slot`` 0 at +offset, slot 1 at -offset, alternating. Two
          followers therefore straddle the master's price rather than stacking.

        * ``offset`` None — DEFAULT_TP_SL_OFFSET is used instead, so followers
          still straddle the master by a known, visible amount. The old
          deterministic +/-(0..20) hash survives only as the fallback for an
          offset that cannot be read as a positive number, so a bad value can
          never stack a follower on the master's exact price.

        Deterministic either way, which matters more than it looks — two legs of
        a pair sharing a master trigger price must land on the SAME follower
        price, or the pair comes apart.
        """
        if price is None:
            return None
        base = round(float(price), 1)
        if offset is None:
            offset = DEFAULT_TP_SL_OFFSET
        if offset is not None:
            try:
                mag = abs(float(offset))
            except (TypeError, ValueError):
                mag = 0.0
            if mag > 0:
                # Slot decides the side, so follower #1 and follower #2 end up
                # straddling the master instead of doubling up on one side.
                sign = 1 if (slot % 2 == 0) else -1
                return round(base + sign * mag, 1)
        h = int(hashlib.sha256(f"{seed}:{base}".encode()).hexdigest(), 16)
        magnitude = h % 21                 # 0..20 inclusive
        sign = 1 if (h >> 7) & 1 else -1
        return round(base + sign * magnitude, 1)

    # ------------------------------------------------------------------
    # TEMPORARY (desk call, 2026-11-24): a follower's SL/TP always triggers
    # AFTER the master's, never before.
    #
    # _jitter_trigger picks the side by follower slot, not by which way the
    # stop triggers, so a follower's stop could sit IN FRONT of the master's.
    # 2026-11-23, P-BTC-59000/60800: master's stops at spot 61050, the
    # follower's at 61100; BTC fell to 61099.9 (low 61056.6), so only the
    # follower was stopped out — and the master kept the pair.
    #
    # A trigger above the current price fires on a rise, so the follower's goes
    # HIGHER; one below fires on a fall, so it goes LOWER. Same offset, always
    # beyond the master's. (Prathav: "+50 upar, -50 neeche … exit always after
    # master … this is a temp fix" — the proper handling of a stopped-out leg is
    # still being designed.)
    _TRIGGER_FIELD = {"spot_price": "spot_price", "mark_price": "mark_price",
                      "last_traded_price": "close"}

    async def _trigger_reference(self, client, symbol: str, trigger_method):
        """The price a stop with this trigger method is compared against, now —
        from the contract's public ticker. None if it cannot be read."""
        field = self._TRIGGER_FIELD.get(trigger_method or "mark_price", "mark_price")
        try:
            t = await client.get_ticker(symbol)
            v = (t or {}).get(field)
            return float(v) if v not in (None, "") else None
        except Exception as e:
            logger.warning(f"stop placement: no {field} for {symbol} ({e})")
            return None

    @staticmethod
    def _trigger_after_master(price, reference, offset=None, rung: int = 0):
        """The follower's trigger: `(rung + 1) x offset` BEYOND the master's
        `price`, on the side away from `reference` (the current price), so it
        fires after the master's.

        THE RUNG IS WHAT KEEPS TWO FOLLOWERS APART. Every follower of a master
        used to be placed at exactly one offset beyond him, so a master with two
        copies had both of their stops on the SAME price -- which is the pack of
        identical stops the offset was introduced to break up. 2026-11-26,
        Dhwani's desk: master's SL at 64,000 and BOTH Dhwani1 and Dhwani2 at
        64,050. They would have been stopped out in the same instant, at the
        same price, each making the other's fill worse.

        So the rung multiplies: follower 1 at +offset, follower 2 at +2x, and so
        on, all on the far side of the master. The exit order becomes master,
        then follower 1, then follower 2 -- which is the desk's rule (a
        follower never exits before its master) extended to each other.

        Without a reference -- or if going beyond would reach zero or below --
        the master's own price: never in front of it, and never a stop that
        cannot fire."""
        if price is None:
            return None
        base = round(float(price), 1)
        try:
            mag = abs(float(offset if offset not in (None, "") else DEFAULT_TP_SL_OFFSET))
        except (TypeError, ValueError):
            mag = DEFAULT_TP_SL_OFFSET
        try:
            step = max(1, int(rung) + 1)
        except (TypeError, ValueError):
            step = 1
        mag *= step
        if not mag or reference is None:
            return base
        ref = float(reference)
        if base == ref:
            return base
        out = round(base + mag, 1) if base > ref else round(base - mag, 1)
        # A deeper rung can push the trigger through zero on a cheap contract.
        # Falling back to the master's own price keeps the stop live; silently
        # returning a negative would place a trigger that can never fire.
        return out if out > 0 else base

    async def _follower_trigger(self, client, follower: dict, symbol: str, stop_price,
                                trigger_method, owner_id=None, master_id=None):
        """Where this follower's copy of the master's SL/TP triggers — always at
        or beyond the master's, one ladder rung per follower (see
        _trigger_after_master).

        The slot was fetched here and THROWN AWAY, so every follower of a master
        landed on the identical trigger. Seen on 2026-11-26 with Dhwani1 and
        Dhwani2 both at 64,050 behind a master at 64,000."""
        if stop_price is None:
            return None
        off, slot = await self._tp_sl_params(follower, owner_id, master_id)
        ref = await self._trigger_reference(client, symbol, trigger_method)
        out = self._trigger_after_master(stop_price, ref, offset=off, rung=slot)
        if ref is None:
            logger.warning(
                f"stop placement: could not read the current price for {symbol} — "
                f"{follower.get('name')}'s trigger placed AT the master's {out}, not beyond it"
            )
        return out

    @staticmethod
    async def _position_size(client, symbol: str) -> float:
        """Live absolute position size for a symbol on the given client (0 if none)."""
        try:
            for p in await client.get_positions():
                s = p.get("product_symbol") or p.get("symbol")
                if s == symbol:
                    return abs(float(p.get("size") or 0))
        except Exception as e:
            logger.warning(f"Position size fetch failed for {symbol}: {e}")
        return 0.0

    @staticmethod
    async def _position_size_signed(client, symbol: str) -> float:
        """Live SIGNED position size (negative = short, positive = long; 0 if none)."""
        try:
            for p in await client.get_positions():
                s = p.get("product_symbol") or p.get("symbol")
                if s == symbol:
                    return float(p.get("size") or 0)
        except Exception as e:
            logger.warning(f"Signed position fetch failed for {symbol}: {e}")
        return 0.0

    async def _live_signed_fresh(self, client, symbol: str):
        """The follower's signed position, read FRESH, with failure DISTINCT
        from flat.

        _position_size_signed returns 0.0 both when the follower is flat and
        when the read threw, which is fine for sizing a new order and wrong for
        this: "flat" tells a correction to stand down, so a failed read would
        look like permission to skip — or, in the other direction, like
        permission to act on nothing.

        Deliberately uncached. The engine keeps a 3s position cache for the
        ladder bursts, and reading a cached number here would defeat the entire
        point of re-reading.
        """
        try:
            for p in await client.get_positions():
                if (p.get("product_symbol") or p.get("symbol")) == symbol:
                    return float(p.get("size") or 0)
            return 0.0
        except Exception as e:
            logger.warning(f"fresh position read failed for {symbol}: {e}")
            return None

    async def _discrepancy_still_true(self, mkey, kind: str, fol: dict,
                                      sym: str, target) -> bool:
        """Is this discrepancy still true at the moment we SPEAK about it?

        The correction paths all take a last look before they act: `fsz` is the
        pass's opening read and several exchange round trips have gone by since.
        The ALERT path did not. It spoke from the opening read, so it could
        announce a gap that had already closed while the pass was deciding.

        2026-11-25 22:55:51 IST, Dhwani1 on C-BTC-63200-261126. The master
        bought his -3000 short back by hand in two pieces. The follower's limit
        did not fill, so the copy fell back to market and that fill took 7.2s;
        for those seconds the master was flat and the follower still held 473
        lots. The sweep saw it on two passes, raised "LEG THE MASTER DOES NOT
        HOLD -- follower 473, target 0", and the message went out at 22:55:51,
        four seconds AFTER the fallback filled at 22:55:47.4 and the leg was
        flat. Nothing was wrong by the time anyone read it. (The force-close in
        the same pass was correctly blocked by the leg lock, so no double order
        -- the only thing that escaped was the alert.)

        Two questions, in order:

        1. Is the live mirror holding this leg right now? That is POSITIVE
           evidence of a copy in flight, not of a fault.
        2. Does the exchange still show the gap? Re-read, uncached.

        An unreadable book is never permission to stay quiet -- same rule the
        correction paths use. On a failed read this returns True and the alert
        goes out.
        """
        if leg_locks.is_busy(mkey, sym):
            logger.info(
                f"reconcile: not alerting on {fol.get('name')} {sym} ({kind}) "
                f"— the live mirror is working this leg right now; a copy in "
                f"flight is not a mismatch"
            )
            return False
        client = await self._get_follower_client(fol)
        if client is None:
            return True
        live = await self._live_signed_fresh(client, sym)
        if live is None:
            return True          # unreadable: say it, do not swallow it
        now = abs(float(live))
        tgt = abs(float(target or 0))
        if kind == "close":
            still = now >= 1
        elif kind == "open":
            still = now < 1
        else:                    # trim / topup / hold — a size gap
            room = max(1.0, tgt * (RECON_SIZE_TOLERANCE_PCT / 100.0))
            still = abs(now - tgt) > room
        if not still:
            logger.info(
                f"reconcile: not alerting on {fol.get('name')} {sym} ({kind}) "
                f"— it settled while the pass was deciding (now {live:+.0f}, "
                f"target {tgt:.0f})"
            )
        return still

    @staticmethod
    def _still_worth_acting(planned: int, live_signed, want_signed, target=None,
                            adding: bool = False):
        """Re-size a correction against the position as it is RIGHT NOW.

        A reconcile pass reads the follower's book at the top and then spends
        several exchange round trips deciding — checking the master's working
        orders, looking up missed exits, cancelling the follower's own stuck
        closes — before it finally places anything. The size it places is the
        one it computed before all of that. If the leg moved in between, the
        correction is sized against a position that no longer exists.

        reduce_only caps the damage on a trim or a close: the follower can
        never be flipped to the other side. It does not stop an over-trim when
        the leg has already shrunk, and it does not apply at all to a top-up,
        which adds.

        Returns the quantity to send, or 0 to stand down. Always the SMALLER of
        what was planned and what is now true: under-correcting is picked up by
        the next pass ten seconds later, over-correcting is a real trade in the
        wrong direction.
        """
        if live_signed is None:
            return 0                      # unreadable — never act on an unknown
        if live_signed == 0:
            return 0                      # leg already gone
        if (live_signed > 0) != (want_signed > 0):
            return 0                      # flipped side; this correction is stale
        now_held = int(abs(live_signed))
        if target is None:                # full close: cover what is actually held
            return max(0, min(int(planned), now_held))
        gap = (int(target) - now_held) if adding else (now_held - int(target))
        if gap < 1:
            return 0                      # settled itself while we were deciding
        return max(0, min(int(planned), gap))

    async def _place_order_with_retry(self, client, attempts: int = 2, delay: float = 5.0, **kwargs):
        """Place an order, retrying TRANSIENT failures (network / 5xx / 429 /
        timeout) after `delay` seconds — the teammate's "wait 5s then retry"
        rule. A 4xx validation error (e.g. reduce-only side mismatch, bad price)
        is deterministic, so we don't waste retries on it; it's raised at once
        for the caller to log. The 30s reconcile pass is the longer-term retry."""
        # A TIMEOUT OR 5xx DOES NOT MEAN THE ORDER WAS NOT PLACED. The request
        # may have reached Delta and only the response been lost; retrying then
        # rests a SECOND copy (an entry, not reduce_only — nothing caps it).
        # So every order here carries its own client_order_id, and before a
        # retry the follower's book is checked for it: found means the first
        # attempt landed, and that is the answer. If the retry still goes out
        # while the first is resting, Delta rejects the duplicate id itself
        # ("unique across all open orders of the user").
        import uuid
        kwargs.setdefault("client_order_id", "me" + uuid.uuid4().hex[:28])   # alphanumeric
        cid = kwargs["client_order_id"]
        last = None
        for i in range(max(1, attempts)):
            try:
                return await client.place_order(**kwargs)
            except Exception as e:
                last = e
                status = getattr(getattr(e, "response", None), "status_code", None)
                if status is not None and 400 <= status < 500 and status != 429:
                    raise  # permanent client error — retrying won't help
                if i < attempts - 1:
                    logger.warning(
                        f"place_order transient failure ({status or e}); checking whether it "
                        f"landed, retrying in {delay:.0f}s "
                        f"[{kwargs.get('symbol')} {kwargs.get('side')} {kwargs.get('size')} cid={cid}]"
                    )
                    await asyncio.sleep(delay)
                    landed = await self._find_order_by_cid(client, cid)
                    if landed:
                        logger.warning(
                            f"place_order: the 'failed' order {cid} reached the exchange after all "
                            f"(order {landed.get('id')}) — not placing it again"
                        )
                        return {"result": landed}
        raise last

    @staticmethod
    async def _find_order_by_cid(client, cid):
        """This follower's order carrying client_order_id `cid`, from its open
        orders or recent history; None if not found or unreadable."""
        try:
            for st in ("open", "pending"):
                for o in await client.get_open_orders(state=st) or []:
                    if str(o.get("client_order_id") or "") == str(cid):
                        return o
        except Exception:
            pass
        try:
            for o in await client.get_order_history(page_size=50) or []:
                if str(o.get("client_order_id") or "") == str(cid):
                    return o
        except Exception:
            pass
        return None

    def _get_master_client(self, master_row: dict):
        """Reusable DeltaClient for the master, kept alive across calls.

        Four hot helpers (_master_position_size, _master_position_signed,
        _master_recent_fill_ts, _classify_master_exit) each used to CONSTRUCT and
        close a DeltaClient per call. Every construction is a fresh httpx client,
        so every call paid a full TLS handshake to Delta — several times per
        15-second reconcile pass, per symbol. That handshake cost sat directly on
        the event loop and was a large part of why signed orders were reaching the
        exchange 13-21s late.

        Keyed on api_key too, so rotating credentials transparently builds a new
        client rather than reusing a stale one."""
        if not master_row:
            return None
        # THE SECOND AND LAST PLACE A CLIENT IS BUILT — and here paper is
        # REFUSED, not branched. A paper master would drive real followers off
        # invented trades, which is the one thing in this system that could lose
        # somebody else's money. The API refuses to create one and PaperClient
        # refuses to be constructed for one; this is the third guard, on the
        # path that would actually do the damage.
        if is_paper(master_row):
            logger.error(
                "%s is a PAPER account and cannot act as a master — refusing to "
                "build a client for it. Its followers will not be copied.",
                master_row.get("name"),
            )
            return None
        key = (master_row.get("id"), master_row.get("api_key"))
        client = self._master_clients.get(key)
        if client is None:
            client = DeltaClient(
                master_row["api_key"], master_row["api_secret"],
                master_row.get("environment", "demo"),
            )
            # Only ever one live client per master; drop any older credential.
            for stale in [k for k in self._master_clients if k[0] == key[0]]:
                old = self._master_clients.pop(stale, None)
                if old is not None:
                    asyncio.create_task(old.close())
            self._master_clients[key] = client
        return client

    async def _live_order_ids(self, client, account_id, fresh: bool = False):
        """Set of the follower's resting order ids, cached briefly per account.

        Returns None if the orders couldn't be read at all (callers must then
        assume the order IS live — see _order_is_live)."""
        if not fresh and account_id:
            hit = self._open_orders_cache.get(account_id)
            if hit and (time.time() - hit[1]) < self._OPEN_ORDERS_TTL:
                return hit[0]
        # ONE ENTRY PER ORDER ID. Delta returns the SAME order under both
        # state filters, so this loop sees each resting order twice. `ids` is a
        # set and never noticed; `raw` is a list and did.
        #
        # _follower_resting_cover sums `raw`, so every resting order counted
        # double. 2026-11-27, JD algo3 on P-BTC-58000-271126: the master was
        # working two exit rungs of 2750, the follower had ONE copy of 2749
        # resting, and the cover came out as 5498 of a 5498 position. Fully
        # covered, so the second rung was refused -- "wanted 2749 but 5498 of
        # 5498 is already covered -- placing 0" -- every 30 seconds for hours.
        # The follower would have exited half and then nothing, left holding
        # 2749 against a flat master.
        #
        # The same overlap is already deduped in _master_exit_rungs (where the
        # comment says it would be "double-weighted in the allocation"), in the
        # protection sweep, in trade_listener and in the positions API. It was
        # missed here, where it is summed rather than matched.
        ids, ok, raw, seen = set(), False, [], set()
        for st in ("open", "pending"):
            try:
                for o in await client.get_open_orders(state=st):
                    oid = o.get("id")
                    ids.add(str(oid))
                    key = str(oid) if oid is not None else None
                    if key is not None:
                        if key in seen:
                            continue
                        seen.add(key)
                    raw.append(o)
                ok = True
            except Exception:
                pass
        if not ok:
            return None
        if account_id:
            self._open_orders_cache[account_id] = (ids, time.time())
            # The same listing, kept whole. _follower_resting_cover needs sizes
            # and sides, not just ids, and paying for a second identical REST
            # call on the close path is exactly the volume that delayed orders
            # past Delta's signature window in July.
            self._open_orders_raw[account_id] = (raw, time.time())
        return ids

    @staticmethod
    async def _resting_same_side(client, symbol: str, side: str):
        """Lots this follower already has RESTING on `symbol` on `side` (plain
        orders only — stops/TPs are protection, not a trade in flight), read
        FRESH from the exchange. None if the book cannot be read.

        Sizing from the position alone ("share minus what it holds") cannot see
        an order of ours that is placed but not yet filled — the copy of the
        master's previous order, still in its 5s window — and sizes that part
        again.

        ONE ENTRY PER ORDER ID, for the same reason as _live_order_ids: Delta
        returns the same order under both state filters, and this SUMS what it
        sees. Doubled here means the follower looks like it already has twice
        the lots resting that it does, so the next entry is sized short or
        skipped outright — the entry-side twin of the missing exit rung on
        JD algo3 / P-BTC-58000-271126."""
        try:
            total, seen = 0, set()
            for st in ("open", "pending"):
                for o in await client.get_open_orders(state=st) or []:
                    oid = o.get("id")
                    if oid is not None:
                        if str(oid) in seen:
                            continue
                        seen.add(str(oid))
                    if (o.get("product_symbol") or o.get("symbol")) != symbol:
                        continue
                    if o.get("stop_order_type") or o.get("stop_price"):
                        continue
                    if (o.get("side") or "").lower() != (side or "").lower():
                        continue
                    unf = o.get("unfilled_size")
                    total += int(abs(float(unf if unf is not None else (o.get("size") or 0))))
            return total
        except Exception:
            return None

    async def _held_plus_resting(self, client, symbol: str, side: str, cached_held: int) -> int:
        """What the follower holds, read FRESH, plus what it already has resting
        on `side` — for sizing a FILLED master entry.

        A filled entry opens "share of the master's position minus what the
        follower holds", which cannot see our copy of his PREVIOUS order, placed
        but not yet filled (or filled inside the 3s holding cache). Two master
        entries filling seconds apart then opened the first one's part twice:
        A opens 17, B reads held 0 and opens 34 -> 51 against a share of 34.
        Falls back to `cached_held` if the fresh read fails."""
        fresh = await self._live_signed_fresh(client, symbol)
        held = int(abs(fresh)) if fresh is not None else int(cached_held)
        return held + int((await self._resting_same_side(client, symbol, side)) or 0)

    async def _follower_resting_cover(self, client, account_id, symbol: str,
                                      signed_pos: float) -> float:
        """How much of this follower's position is ALREADY covered by resting
        orders that would reduce it.

        A close is sized from the position alone: "follower holds 3200, so
        cover 3200". It never asked how much cover was already sitting there,
        so a position that was fully covered got covered again.

        2026-11-19 22:19-22:21, JD algo3 on C-BTC-65000/65200: the same master
        rung was mirrored five times, roughly every 30 seconds, a fresh 3200-lot
        reduce-only each time. Each one vanished at the exchange -- there was
        nothing left to reduce -- so the next sweep saw no live mirror and
        placed again. That account was also being traded directly by its owner,
        whose own close orders already covered the whole position.

        Stops, take-profits and brackets are excluded: they are protection, not
        an exit in flight, and counting them would stop us ever closing a
        protected leg.

        Returns 0.0 when the book cannot be read -- the caller then behaves as
        it always did rather than refusing to close on an unknown.
        """
        if not signed_pos:
            return 0.0
        cached = self._open_orders_raw.get(account_id) if account_id else None
        if not cached or (time.time() - cached[1]) >= self._OPEN_ORDERS_TTL:
            if await self._live_order_ids(client, account_id, fresh=True) is None:
                return 0.0
            cached = self._open_orders_raw.get(account_id)
            if not cached:
                return 0.0
        total = 0.0
        for o in cached[0]:
            if (o.get("product_symbol") or o.get("symbol")) != symbol:
                continue
            if o.get("stop_order_type") or o.get("stop_price") or o.get("bracket_order"):
                continue
            oside = (o.get("side") or "").lower()
            # buy reduces a short, sell reduces a long
            if (oside == "buy" and signed_pos < 0) or (oside == "sell" and signed_pos > 0):
                try:
                    total += abs(float(o.get("unfilled_size")
                                       if o.get("unfilled_size") is not None
                                       else o.get("size") or 0))
                except (TypeError, ValueError):
                    continue
        return total

    async def _count_vanished(self, master_order_id, follower_id) -> int:
        """How many times this mirror has been placed and then found gone
        without filling, including this time.

        Returns 0 when Redis cannot be counted. An unreadable counter must
        never block a legitimate mirror — the same direction every other
        fallback in this engine fails in.
        """
        try:
            n = await self.redis.incr(f"vanish:{master_order_id}:{follower_id}")
            await self.redis.expire(f"vanish:{master_order_id}:{follower_id}", 3600)
            return int(n)
        except Exception as e:
            logger.debug("vanish counter unavailable for %s: %s", master_order_id, e)
            return 0

    async def _cap_close_to_room(self, client, follower, symbol: str, side: str,
                                 qty: int, follower_held: int, signed) -> int:
        """Trim a close down to the cover the follower has ROOM for.

        Kept out of _mirror_place deliberately: that function is long enough
        that two more conditionally-bound locals in it are two more chances for
        the UnboundLocalError class of bug that took the reconciler down on
        2026-11-20. In here they are bound on every path.
        """
        _signed = signed if signed else (follower_held if side == "sell" else -follower_held)
        covered = await self._follower_resting_cover(
            client, follower["id"], symbol, _signed)
        room = int(max(0.0, float(follower_held) - covered))
        if qty <= room:
            return qty
        logger.info(
            f"Close for {follower['name']} on {symbol}: wanted {qty} but "
            f"{covered:.0f} of {follower_held} is already covered by resting "
            f"orders — placing {room}"
        )
        return room

    async def _order_is_live(self, client, order_id: str, account_id=None) -> bool:
        """True if the given order id is still resting (open/pending).

        This is the single hottest call in the engine: the master re-sends the
        same resting order on every WS update and every reconcile pass, and each
        repeat asked the exchange twice (open + pending) PER FOLLOWER. That REST
        volume was congesting the event loop badly enough to delay order placement
        past Delta's ~5s signature window, so orders were being rejected outright
        with expired_signature (13-21s late, observed 2026-07-30).

        Cached, but ASYMMETRICALLY, because the two wrong answers are not equally
        costly. A stale "live" just skips a re-place for a few seconds and the
        reconciler covers it. A stale "not live" makes us place a DUPLICATE order.
        So a cache hit can only ever answer YES; anything not in the cached set is
        re-checked fresh before we act on it.

        On any read failure, return True — never risk double-placing because a
        status check hiccuped."""
        cached = await self._live_order_ids(client, account_id)
        if cached is not None and str(order_id) in cached:
            return True  # fast path: still resting, no REST call needed
        fresh = await self._live_order_ids(client, account_id, fresh=True)
        if fresh is None:
            return True  # couldn't read — assume live rather than duplicate
        return str(order_id) in fresh

    async def _close_follower_position(self, client, symbol: str, name: str = "") -> None:
        """Market-close (reduce-only) any remaining follower position on `symbol`.
        No-op if the follower is already flat (e.g. its own bracket closed it)."""
        try:
            positions = await client.get_positions()
            pos = next((p for p in positions
                        if (p.get("product_symbol") == symbol or p.get("symbol") == symbol)
                        and float(p.get("size") or 0) != 0), None)
            if not pos:
                return
            sz = float(pos.get("size") or 0)
            qty = int(abs(sz))
            side = "buy" if sz < 0 else "sell"  # close a short with buy, a long with sell
            resp = await client.place_order(
                symbol=symbol, side=side, size=qty, order_type="market_order", reduce_only=True,
            )
            oid = resp.get("id") or resp.get("result", {}).get("id")
            logger.info(f"Closed {name} position on {symbol}: {side} {qty} (reduce-only, matching master exit) order {oid}")
        except Exception as e:
            logger.error(f"Failed to close {name} position on {symbol}: {e}")

    @staticmethod
    def _mid(master_row: dict | None) -> str:
        """Which master a cached answer belongs to.

        These caches were keyed on the SYMBOL alone while one engine serves
        every master, so two desks trading the same contract overwrote each
        other's answers. Both held P-BTC-61600-191126 on 2026-11-19, and within
        the TTL whichever asked second was handed the other's position size.

        The 20s exit classification was the dangerous one: it decides whether a
        follower's orphan is force-closed (the master closed by hand) or left to
        its own stop (the master's SL/TP hit). Answered from the wrong master,
        it closes a position that should have been left alone, or leaves one
        that should have gone.

        No evidence it has mis-fired yet — found by looking for the shape rather
        than from a symptom. Falling back to "" on a missing row keeps the old
        behaviour for that one call rather than raising on the order path.
        """
        return str((master_row or {}).get("id") or "")

    async def _classify_master_exit(self, master_row: dict, symbol: str) -> str:
        """How did the master most recently CLOSE its position on `symbol`?

        Returns one of:
          "sl_tp"   — the last fill on the symbol came from a stop (SL/TP trigger
                      or close-on-trigger bracket). The follower's own jittered
                      stop sits at ~the same price and will close it, so reconcile
                      should LEAVE the follower alone (force-closing just churns).
          "manual"  — the last fill was a plain market/limit close (a manual /
                      discretionary close the live copy missed). The follower's
                      stop is far from price and will NEVER hit, so the follower
                      is an orphan reconcile must close.
          "unknown" — couldn't determine (REST error, or no filled order for the
                      symbol in the recent history window). Caller LEAVES the
                      position and retries next pass — we never force-close on a
                      guess.

        Reads the master's own order history, so it works even when the live WS
        dropped the master's close (the exact case reconcile exists for). Cached
        ~_MASTER_EXIT_TTL s per symbol so the 10s loop doesn't re-pull history
        every pass while waiting."""
        if not master_row:
            return "unknown"
        cached = self._master_exit_cache.get((self._mid(master_row), symbol))
        if cached and (time.time() - cached[1]) < self._MASTER_EXIT_TTL:
            return cached[0]
        try:
            history = await self._get_master_client(master_row).get_order_history(page_size=100)
        except Exception as e:
            logger.warning(f"classify_master_exit: order-history fetch failed for {symbol}: {e}")
            return "unknown"  # transient — do NOT cache; retry next pass

        # Master is flat, so the most recent FILLED order on the symbol is the one
        # that closed it (whether or not reduce_only was set — a manual close via
        # the exchange UI doesn't always set the flag). A stop_order_type on that
        # order => the master exited via SL/TP; anything else => a manual close.
        def _created(o):
            return str(o.get("created_at") or o.get("updated_at") or "")
        result = "unknown"
        for o in sorted(history, key=_created, reverse=True):
            if (o.get("product_symbol") or o.get("symbol")) != symbol:
                continue
            # size - unfilled_size, NOT filled_size: /v2/orders/history does not
            # return a filled_size field at all. Verified against live Delta
            # 2026-09-01 — 0 of 50 rows carried the key, so this test read every
            # order as unexecuted and the function returned "unknown" for EVERY
            # exit since it was written (11h of logs: zero successful
            # classifications, zero REST errors). Every master exit therefore fell
            # through to the STALE_ORPHAN_SEC timeout instead of being identified
            # in seconds. _filled_size() already handles this and is used by five
            # other call sites; order_executor notes the same ("Delta exposes
            # unfilled_size, not filled_size").
            if self._filled_size(o) <= 0:
                continue  # never executed (e.g. a cancelled resting order)
            result = "sl_tp" if o.get("stop_order_type") else "manual"
            break
        if result != "unknown":
            self._master_exit_cache[(self._mid(master_row), symbol)] = (result, time.time())
            logger.info(f"classify_master_exit: {symbol} -> {result}")
        return result

    async def _missed_exit_ids(self, follower: dict, symbol: str) -> str:
        """Master EXIT order ids on `symbol` that never reached this follower, per
        the order-ID ledger — comma-joined for logging.

        This is the audit trail the position-only reconciler never had: when we
        heal a mismatch we can now name the master order that caused it, instead
        of just reporting a net size difference. Diagnostic only — the heal itself
        never depends on it, so an empty result never blocks the fix."""
        try:
            rows = await ledger.missing_for_follower(
                self.redis, follower.get("owner_id"), symbol, follower.get("id"),
                kind="exit",
            )
            return ", ".join(str(r.get("master_order_id")) for r in rows[:5])
        except Exception as e:
            logger.debug(f"ledger lookup failed for {symbol}: {e}")
            return ""

    async def _cancel_follower_stops(self, client, symbol: str, name: str = "") -> None:
        """Cancel any resting SL/TP (stop) orders the follower still has on
        `symbol`. Called after force-closing an orphaned master-flat leg so no
        protective order is left resting on a now-flat position."""
        try:
            for st in ("open", "pending"):
                try:
                    for o in await client.get_open_orders(state=st):
                        if (o.get("product_symbol") or o.get("symbol")) != symbol:
                            continue
                        if not o.get("stop_order_type"):
                            continue  # only protective (SL/TP) orders
                        try:
                            await client.cancel_order(str(o.get("id")), product_id=o.get("product_id"))
                            logger.info(f"reconcile: cancelled stale {o.get('stop_order_type')} on {symbol} for {name} (orphan close)")
                        except Exception as e:
                            logger.warning(f"reconcile: failed to cancel stale stop on {symbol} for {name}: {e}")
                except Exception:
                    pass
        except Exception as e:
            logger.warning(f"reconcile: cancel-stops sweep failed on {symbol} for {name}: {e}")

    async def _follower_close_qty(self, client, follower: dict, symbol: str, master_row: dict, ref_price: float = 0.0):
        """How many lots the follower should CLOSE to rebalance to the master's
        REMAINING position: follower_current - floor(master_remaining × ratio).
        A small master trim therefore closes ~nothing on a small follower.
        Returns (close_qty, follower_current); close_qty is None if the master
        size can't be read (caller falls back)."""
        master_remaining = await self._master_position_size(master_row, symbol)
        current = await self._position_size(client, symbol)
        if master_remaining is None:
            return None, current
        # round_up=True to match the trim, the top-up and the post-cancel settle.
        # This used to floor while they ceil, so on a ratio of ~0.0098 a 3050-lot
        # master leg gave target 29 here and 30 there — the trim closed down to 30
        # and this path then closed one MORE, twice-reducing the follower off a
        # single 1-lot difference (observed live 2026-07-30 on P-BTC-60000,
        # P-BTC-60500 and C-BTC-67500). min_one=False so a fully-exited master can
        # still take the follower to 0.
        target = self.risk_engine.calculate_follower_quantity(
            master_remaining, ref_price, follower, round_up=True, min_one=False
        )
        # Master still holds but the ratio gave 0 => sizing unavailable, not "close
        # everything". Return None so the caller treats it as undeterminable.
        if master_remaining and int(target) < 1:
            logger.warning(
                "Close sizing unavailable for %s on %s (master holds %s) — not forcing a close",
                follower.get("name"), symbol, master_remaining,
            )
            return None, current
        close_qty = max(0, int(current) - int(target))
        # Same deadband as every other resize path, so ratio noise can't trigger a
        # forced close the reconciler would just undo.
        if close_qty < _size_deadband(target):
            close_qty = 0
        return close_qty, current

    async def _master_position_size(self, master_row: dict, symbol: str, fresh: bool = False):
        """Live absolute master position size for a symbol (cached ~3s so a burst
        of cancels doesn't hammer REST). Pass fresh=True to bypass the cache when
        the answer must be current (e.g. deciding if an SL/TP cancel is a hit).
        Returns None if it can't be determined."""
        if not master_row:
            return None
        if not fresh:
            cached = self._master_pos_cache.get((self._mid(master_row), symbol))
            if cached and (time.time() - cached[1]) < self._MASTER_POS_TTL:
                return cached[0]
        try:
            size = await self._position_size(self._get_master_client(master_row), symbol)
            self._master_pos_cache[(self._mid(master_row), symbol)] = (size, time.time())
            return size
        except Exception as e:
            logger.error(f"Master position size fetch failed for {symbol}: {e}")
            return None

    async def _follower_held(self, client, account_id, symbol: str) -> int:
        """The follower's absolute held size, cached ~3s across a ladder burst."""
        key = (account_id, symbol)
        hit = self._follower_pos_cache.get(key)
        if hit and (time.time() - hit[1]) < self._FOLLOWER_POS_TTL:
            return hit[0]
        try:
            held = int(abs(float(await self._position_size(client, symbol))))
        except Exception:
            return 0
        self._follower_pos_cache[key] = (held, time.time())
        return held

    async def _master_resting_exits(self, master_row: dict, symbol: str, fresh: bool = False):
        """The master's resting plain reduce-only limits (its EXIT ladder)."""
        return await self._master_resting_orders(master_row, symbol, reduce_only=True, fresh=fresh)

    async def _master_resting_entries(self, master_row: dict, symbol: str, fresh: bool = False):
        """The master's resting plain non-reduce-only limits (its ENTRY ladder)."""
        return await self._master_resting_orders(master_row, symbol, reduce_only=False, fresh=fresh)

    async def _master_resting_orders(self, master_row: dict, symbol: str, reduce_only: bool,
                                     fresh: bool = False):
        """The master's resting plain limits on `symbol`, as [(order_id, size)],
        filtered to reduce-only (exits) or not (entries). Cached ~3s so a ladder
        placed as a burst is allocated off one consistent snapshot.

        Returns None if the order book could NOT be read. That distinction is the
        safety property of this whole path: None means "don't know", and a caller
        must never treat it as "the master has nothing resting". Reading it as
        empty would allocate zero cover to every rung — or, in a desired-state
        pass, cancel every exit order the follower has. A late copy is
        recoverable; a follower stripped of its exits in a fast move is not.
        (Same failure shape as get_positions returning [] on error.)

        Stops, take-profits and brackets are excluded: they are reduce_only too,
        but they are RESTING COVER, not a close-now ladder, and the
        is_protective_order branch already sizes them proportionally.
        """
        if not master_row or not symbol:
            return None
        ck = (self._mid(master_row), symbol, bool(reduce_only))
        cached = self._master_exits_cache.get(ck)
        if not fresh and cached and (time.time() - cached[1]) < self._MASTER_EXITS_TTL:
            return cached[0]
        client = self._get_master_client(master_row)
        if client is None:
            return None
        rungs, ok = [], False
        for state in ("open", "pending"):
            try:
                orders = await client.get_open_orders(state=state)
            except Exception as e:
                logger.warning(f"Could not read master resting orders ({state}) for {symbol}: {e}")
                continue
            # Read succeeded — an EMPTY book is a real answer, unlike a failure.
            ok = True
            for o in orders:
                if (o.get("product_symbol") or o.get("symbol")) != symbol:
                    continue
                if bool(o.get("reduce_only")) != bool(reduce_only):
                    continue
                if o.get("stop_order_type") or o.get("stop_price") or o.get("bracket_order"):
                    continue
                oid = o.get("id")
                try:
                    # What is still RESTING. A part-filled order's filled lots
                    # are already in the master's position; counting its full
                    # size as well counts them twice.
                    _unf = o.get("unfilled_size")
                    size = abs(float(_unf if _unf is not None else (o.get("size") or 0)))
                except (TypeError, ValueError):
                    continue
                if oid is not None and size > 0:
                    rungs.append((str(oid), size))
        if not ok:
            return None  # unreadable — NOT "nothing resting"
        # An order can surface in both states across the two pages; keep one rung
        # per id or it would be double-weighted in the allocation.
        seen, deduped = set(), []
        for oid, size in rungs:
            if oid not in seen:
                seen.add(oid)
                deduped.append((oid, size))
        self._master_exits_cache[ck] = (deduped, time.time())
        return deduped

    async def _master_working_reducer(self, master_row: dict, symbol: str, msz: float):
        """Is the master still WORKING an order on `symbol` that would reduce his
        position there?

        True means his exit is in progress — his position is dropping in pieces
        while ours has not moved yet, so a follower that looks over-exposed is a
        copy mid-flight, not a fault. False means his order reached a terminal
        state and whatever gap is left is real.

        Returns None when the order book could not be READ, which is not the same
        as "he has nothing working". The caller must not treat an unreadable book
        as permission to trim.

        Derived from the SIDE against his position, not the reduce_only flag: the
        exchange does not always set that flag, and the reconciler already derives
        the follower's own stuck-close the same way a few lines below. Stops, TPs
        and brackets are excluded — they are resting cover, not an exit in flight.
        """
        if not master_row or not symbol or not msz:
            return False
        client = self._get_master_client(master_row)
        if client is None:
            return None
        ck = ("working", self._mid(master_row), symbol)
        cached = self._master_exits_cache.get(ck)
        if cached and (time.time() - cached[1]) < self._MASTER_EXITS_TTL:
            return cached[0]
        working, ok = False, False
        for state in ("open", "pending"):
            try:
                orders = await client.get_open_orders(state=state)
            except Exception as e:
                logger.warning(f"Could not read master working orders ({state}) for {symbol}: {e}")
                continue
            ok = True
            for o in orders:
                if (o.get("product_symbol") or o.get("symbol")) != symbol:
                    continue
                if o.get("stop_order_type") or o.get("stop_price") or o.get("bracket_order"):
                    continue
                oside = (o.get("side") or "").lower()
                # buy reduces a short, sell reduces a long
                if (oside == "buy" and msz < 0) or (oside == "sell" and msz > 0):
                    working = True
                    break
            if working:
                break
        if not ok:
            return None  # unreadable — NOT "nothing working"
        self._master_exits_cache[ck] = (working, time.time())
        return working

    async def _master_position_signed(self, master_row: dict, symbol: str, fresh: bool = False):
        """Live SIGNED master position for a symbol (negative=short, positive=long,
        0=flat). Cached ~3s. Used to tell whether a master order OPENS or CLOSES:
        an order opposite the master's held side is a close/reduce, even when the
        master didn't set the reduce_only flag. Returns None if undeterminable."""
        if not master_row:
            return None
        if not fresh:
            cached = self._master_signed_cache.get((self._mid(master_row), symbol))
            if cached and (time.time() - cached[1]) < self._MASTER_POS_TTL:
                return cached[0]
        try:
            signed = await self._position_size_signed(self._get_master_client(master_row), symbol)
            self._master_signed_cache[(self._mid(master_row), symbol)] = (signed, time.time())
            return signed
        except Exception as e:
            logger.error(f"Master signed position fetch failed for {symbol}: {e}")
            return None

    # How long to keep asking when the master reads FLAT straight after one of
    # his own orders filled. Three attempts, 250ms apart, so at most 500ms is
    # added — and only on the branch below, which fired 6 times in 3077 mirror
    # events (0.2%) on 2026-11-30.
    _FLAT_RECHECK_ATTEMPTS = 3
    _FLAT_RECHECK_PAUSE = 0.25

    async def _master_flat_or_lagging(self, master_row: dict, symbol: str):
        """The master's signed position, asked AGAIN while it reads flat.

        A flat read right after one of the master's orders filled is the single
        input that decides whether that order OPENED a position or CLOSED one,
        and it is exactly when the read is least trustworthy: Delta reports the
        fill before its position endpoint catches up.

        2026-11-30 00:31:56, P-BTC-58000-301126 — the master opened a 3300
        short:

            .613  position reads 0 -> "master is now FLAT, this order closed
                  the position"
            .683  the position event arrives:  size = -3300
            .959  "follower holds +0 — not reducible by a sell, skipping"

        Seventy milliseconds. JD algo3 took none of a 3300-lot position and
        only got it because confirm-copy swept five seconds later.

        One fresh read was already the defence here, and it is not enough,
        because the lag is at the exchange rather than in our cache. So ask
        again, briefly. Both ways of being wrong are expensive — an entry read
        as a close copies nothing, a close read as an entry leaves the follower
        holding what the master has left — which is why this buys better
        evidence instead of changing the default.

        Returns the same shapes _master_position_signed does: a signed size, 0
        for genuinely flat, None for unreadable. Only an exact 0 is retried.
        """
        signed = await self._master_position_signed(master_row, symbol, fresh=True)
        if signed != 0:
            return signed
        for _ in range(max(0, self._FLAT_RECHECK_ATTEMPTS - 1)):
            await asyncio.sleep(self._FLAT_RECHECK_PAUSE)
            signed = await self._master_position_signed(master_row, symbol, fresh=True)
            if signed != 0:
                logger.info(
                    f"{symbol}: master read FLAT but holds {signed:+.0f} on a re-check "
                    f"— the position endpoint was behind the fill. Treating this order "
                    f"as an ENTRY, not a close."
                )
                return signed
        return signed

    def _announce_sweep_fill(self, event, follower, symbol, side,
                             master_order_id, master_qty, qty) -> None:
        """The 30s sweep just placed a resting order the follower did not have.
        Decide whether that is news.

        A place that comes from the sweep means the follower was missing an
        order the master is resting, and the desk wants to be told — that was
        only ever a log line before. But the sweep runs on its own clock and
        cannot tell "the follower never got this" from "the follower is
        getting it right now":

            2026-12-01 00:29:50.677  master places his resting exit (live)
            2026-12-01 00:29:50.766  the sweep runs — 89ms later
            2026-12-01 00:29:52.228  the copy is placed, once, correctly

        JD algo3 was told "the live copy never reached the exchange". It had.
        The order in question, 1730639957, was 0.28 seconds old when the sweep
        looked. Four of these went out in the week to 2026-12-01, on the one
        alert that is supposed to mean the live path is broken.

        So the alarm is held while the master's order is younger than the live
        path could plausibly need. THE GAP IS ALREADY FILLED by the time this
        is called — only the message is in question, and the placement is
        logged either way. An age we cannot read alerts: silence is earned,
        not assumed.

        Lives in its own method rather than inline because _mirror_place is
        already past CPython's 64-local tracking limit, where every added name
        makes test_reconcile_unbound's guard blinder. Moving this block out
        gives that function one fewer local than it had.
        """
        age = _master_order_age(event)
        if age is not None and age < RECONCILE_ALERT_MIN_AGE_SEC:
            logger.info(
                f"sweep placed {follower.get('name')}'s copy of {master_order_id} "
                f"on {symbol} {age:.1f}s after the master placed it — the live "
                f"mirror was still in flight, not missing; no alert"
            )
            return
        waited = "" if age is None else f" after {age:.0f}s"
        asyncio.create_task(tg.notify_mismatch(
            follower.get("name"), symbol, "order",
            follower=0, master=master_qty,
            detail=(f"the master is resting a {side} here and the follower had "
                    f"nothing{waited} — the live copy never reached the exchange"),
        ))
        asyncio.create_task(tg.notify_correction(
            follower.get("name"), symbol, "PLACED", int(qty),
            why="a resting order the follower was missing — "
                "recovered by the 30s order sweep"))

    async def _hold_reason(self, master_row, follower, symbol: str) -> str:
        """One line saying WHY a held leg has not settled yet.

        The hold alert said "we are waiting" and never what for. The usual
        answer is the one thing that decides whether a human should step in:
        the follower's own copy is queued BEHIND the master's at the same
        price, so his fills and its does not.

        2026-12-01, JD algo3 on C-BTC-62800-011226, held for over an hour:

            master   3300 @ 2.2  ->  2049 filled
            follower 3293 @ 2.2  ->     0 filled

        Same price, same side, his order placed first. The follower carried
        2.6x the master's exposure for seventy-four minutes and the message
        never said so.

        Best effort: this runs once per episode now, so it costs two reads per
        held leg, and an unreadable book simply returns "" and the alert goes
        out as it did before. Never let a cosmetic line stop an alert.
        """
        def _fill(orders):
            for o in orders or []:
                if (o.get("product_symbol") or o.get("symbol")) != symbol:
                    continue
                if o.get("stop_order_type") or o.get("stop_price"):
                    continue          # protection, not the exit in flight
                try:
                    sz = float(o.get("size") or 0)
                    unf = float(o.get("unfilled_size") if o.get("unfilled_size")
                                is not None else sz)
                except (TypeError, ValueError):
                    continue
                if sz > 0:
                    return sz - unf, sz, o.get("limit_price")
            return None

        async def _book(client):
            if client is None:
                return None
            seen, out = set(), []
            for st in ("open", "pending"):
                try:
                    for o in await client.get_open_orders(state=st):
                        if o.get("id") in seen:
                            continue
                        seen.add(o.get("id"))
                        out.append(o)
                except Exception:
                    pass
            return out

        try:
            m = _fill(await _book(self._get_master_client(master_row)))
            f = _fill(await _book(await self._get_follower_client(follower)))
        except Exception as e:
            logger.debug("hold reason unavailable for %s: %s", symbol, e)
            return ""
        if not f:
            return ""
        _fd, _fs, _fp = f
        line = f"its own exit: {_fd:.0f} of {_fs:.0f} filled"
        if _fp is not None:
            line += f" @ {_fp}"
        if m:
            _md, _ms, _ = m
            line += f" · the master's: {_md:.0f} of {_ms:.0f}"
            if _fd == 0 and _md > 0:
                line += " — the copy is queued behind his at the same price"
        return line

    async def _master_recent_fill_ts(self, master_row: dict) -> dict:
        """Map {symbol: epoch seconds of the master's MOST RECENT fill}. Used to
        gate reconcile-recovery opens on freshness: after downtime the master
        still holds hours-old positions, and re-entering the follower now (at a
        drifted price) is worse than staying out. Fetches the 100 most recent
        fills once; a symbol absent from that window has had no recent activity
        and is therefore treated as stale. (Prathav, 2026-07-29)"""
        out: dict = {}
        if not master_row:
            return out
        try:
            fills = await self._get_master_client(master_row).get_fills(page_size=100)
            for f in fills:
                sym = f.get("product_symbol") or f.get("symbol")
                ts = _parse_epoch(f.get("created_at"))
                if sym and ts is not None and ts > out.get(sym, 0):
                    out[sym] = ts
        except Exception as e:
            logger.warning(f"reconcile freshness: could not fetch master fills: {e}")
        return out

    async def _get_follower_client(self, follower: dict):
        client = self.connection_manager.get_client(follower["id"])
        if not client:
            try:
                client = await self.connection_manager.connect_account(follower)
            except Exception as e:
                logger.error(f"Failed to connect client for follower {follower['name']}: {e}")
                return None
        return client

    async def process_order_event(self, event: dict) -> None:
        """Mirror a master's resting order onto followers (place), cancel the
        mirrored follower orders (cancel), or — when a master SL/TP fills —
        close followers to match the master's exit (exit)."""
        action = event.get("action")
        master_order_id = str(event.get("master_order_id"))
        if action == "place":
            await self._mirror_place(event, master_order_id)
        elif action == "cancel":
            await self._mirror_cancel(master_order_id, event)
        elif action == "exit":
            await self._sync_followers_to_master_exit(event)
        elif action == "master_stop_filled":
            await self._mark_hands_off(event, master_order_id, "master SL/TP triggered")
        elif action == "master_filled":
            # Delta sends reason=fill on every PARTIAL too (three in 3ms on
            # P-BTC-75200-020926), as state=open while more is coming and
            # state=closed when the order is done.
            _unf = event.get("unfilled_size")
            _complete = (event.get("state") == "closed"
                         or (_unf is not None and float(_unf) <= 0))
            if _complete:
                # The 5s "limit then market" clock starts on the master being
                # FILLED — but only when his order is actually DONE. Starting it on
                # a partial marketed our whole mirror against a fraction of his
                # position, so we overshot and the reconciler trimmed us back:
                # 2026-09-04 C-BTC-88000-040926 TRIMMED by 17 (19 -> 2, master
                # -150) and again by 6 (19 -> 13, master -1123), and C-BTC-85000
                # TRIMMED by 31 (56 -> 25). 89 lots of corrective trading in a day.
                #
                # His resting order is an open order, so ours queues alongside it
                # and waits — that is the point of mirroring it at his price. A
                # 5-10 lot partial must not drag the follower's full share to
                # market. (Prathav, 2026-09-04: wait for the full fill; if he
                # cancels after a partial, settle to what filled.)
                await self._escalate_after_master_fill(event, master_order_id)
                asyncio.create_task(
                    self._confirm_order_copied(event, master_order_id))
            else:
                logger.info(
                    f"master_filled: {event.get('symbol')} order {master_order_id} "
                    f"is a PARTIAL "
                    f"({_unf} of {event.get('size')} still unfilled) — leaving our "
                    f"mirror queued at the master's price, not starting the 5s clock"
                )
        elif action == "sync_protection":
            await self._sync_protection(event)
        elif action == "reconcile_positions":
            await self._reconcile_positions(event)

    async def _confirm_order_copied(self, event: dict, master_order_id: str,
                                    mapping: dict | None = None) -> None:
        """The master's order is FINAL. Confirm each follower actually ended up with
        its share of what the master FILLED, and close any gap.

        Every step of a copy reports on its own action, not on the outcome. On
        2026-09-01 20:24, P-BTC-75200-020926, all of them said success: the mirror
        went out in 0.00s, escalation fired at 5s, the market order filled, the
        ledger recorded the leg. The follower still had 4 lots against a target of
        23, because the size had been computed while the master's 2000-lot order was
        only 324 filled, and nothing asked the question again when the rest landed.
        (Prathav, 2026-09-02: even when it fills, reconfirm we did it the same way.)

        Keyed on the MASTER ORDER ID, so the expected number comes from the master's
        own filled quantity rather than being inferred from a position snapshot, and
        what the follower did is read from the order we actually placed for it.

        Two things keep this from over-opening:

        BOUNDED BY THE POSITION. A laddered entry deliberately gives a rung LESS
        than that rung's own ceil share (30 rungs of 100 lots ceil to 60 follower
        lots against a proportional target of 34), so per-order accounting alone
        would top up every rung. The correction is capped at what the follower's
        POSITION is short of the master's position, which a ladder never exceeds.

        SETTLE FIRST. Our own escalation fill needs a moment to show in the
        follower's position, or we would count it as missing and buy it twice.
        """
        symbol = event.get("symbol")
        if not symbol or event.get("reduce_only"):
            return  # exits are sized on the position target, not an order share
        if mapping is None:
            try:
                mapping = await self.redis.hgetall(f"ordermap:{master_order_id}")
            except Exception as e:
                logger.warning(f"confirm-copy: order map unreadable for {master_order_id}: {e}")
                return

        size = float(event.get("size") or 0)
        unfilled = event.get("unfilled_size")
        master_filled = size - float(unfilled or 0)
        if master_filled < 1:
            return

        await asyncio.sleep(ORDER_CONFIRM_SETTLE_SEC)

        # RE-READ THE MAP. It was read BEFORE the settle above, and the whole
        # point of that sleep is to let the live mirror land — so deciding on
        # the pre-sleep snapshot defeats it. A mirror placed during those
        # seconds was invisible, the map still read empty, and this method
        # concluded "nothing was mirrored" about an order that was resting on
        # the exchange.
        #
        # Everything downstream already handles it correctly once the map is
        # right: the per-follower loop below asks _order_is_live and defers to
        # escalation rather than topping up on top of a resting mirror. That
        # guard simply never had anything to look at.
        #
        # 2026-11-19 04:10, P-BTC-61600-191126. Read at :38.36 — empty. Mirror
        # recorded at :40.57. Woke at :41.50, still holding the empty snapshot,
        # declared nothing mirrored, and marketed 2771 at :42.73. The resting
        # 2768 limit then filled at :44.04, leaving the follower with 5539
        # against a target of 2771.
        #
        # Merged rather than replaced: a caller may have passed a mapping in,
        # and other followers' entries may have landed mid-sleep too.
        try:
            _fresh = await self.redis.hgetall(f"ordermap:{master_order_id}")
            if _fresh:
                mapping = {**(mapping or {}), **_fresh}
        except Exception as e:
            logger.warning(
                f"confirm-copy: could not re-read the order map for "
                f"{master_order_id} after the settle ({e}) — going on with the "
                f"pre-settle view"
            )

        accounts = await self._read_accounts()
        by_id = {a.get("id"): a for a in (accounts or []) if a.get("id")}
        _oid = event.get("owner_id")
        # The master the event names (see _event_master); None if it has been
        # demoted since — then nothing is sized against anyone.
        master_row = self._event_master(accounts, event)
        if master_row is None:
            return
        if not mapping:
            # NOTHING was mirrored for this order. That is not a reason to stop —
            # it is the case most worth checking, because the follower got no order
            # at all. 2026-09-04 04:15:36 IST, P-BTC-78400-040926: the master's sell
            # OPENED a 2400 short, was inferred as a close because his position
            # still read 0 (the fill was milliseconds old and Delta's position
            # endpoint had not caught up), the reduce-only path found nothing to
            # reduce and skipped, and the reconciler had to open 27 lots 21s later.
            # confirm-copy would have caught it at ~3s, except it keyed off an
            # ordermap that was never written.
            # Owner-scoped. _read_accounts here is deliberately unscoped (it also
            # backs the by_id lookups), so without this filter the candidate list
            # spans BOTH tenants: since Algo/Algo2 joined, a Jigar order whose
            # mirror was never recorded could select Algo2 and size a trade on
            # another owner's account from Jigar's balance. Nothing like that has
            # been written — 0 of the last 1,000 trade_copies rows cross owners,
            # because this fallback only fires when nothing was mirrored at all —
            # but that is luck rather than a guard.
            # And THIS MASTER's followers, not every follower of the owner: one
            # owner can run several groups (see the cancel fallback, which sold
            # another group's follower 2602 lots on 2026-11-24).
            mapping = {a["id"]: None for a in (accounts or [])
                       if a.get("id") and not a.get("is_master")
                       and a.get("status") == "active"
                       and self._follows(a, master_row)}
            if not mapping:
                return
            logger.info(
                f"confirm-copy: nothing was mirrored for {master_order_id} on "
                f"{symbol} — checking every active follower against what the "
                f"master actually filled"
            )
        ref_price = event.get("limit_price") or 0.0
        # The rows from _read_accounts are raw DB rows and carry NO master_balance,
        # and auto_ratio divides by it — so every calculate_follower_quantity call
        # below returns 0 ("Auto Ratio UNAVAILABLE") and this whole method exits
        # silently on `int(target) < 1`. That is why confirm-copy logged NOTHING for
        # four days: not bad luck, it could not size anything at all. Seen on
        # 2026-09-07 14:31:57, 3.5s after the C-BTC-82400-080926 completion (the 3s
        # settle) — the reconciler then topped up 23 lots 20s later, doing the job
        # this check exists to do faster. The same trap is documented in
        # _escalate_after_master_fill, where it made the escalation size cap vanish
        # (2026-08-04, P-BTC-63000-040826).
        _mbal = self._master_balance_or_last(
            float(master_row.get("allocated_balance") or master_row.get("balance")
                  or master_row.get("available_margin") or 0.0),
            master_row,
        )
        entry = await ledger.get_entry(self.redis, master_order_id) or {}
        legs = entry.get("legs") or {}

        for follower_id in list(mapping.keys()):
            fid = follower_id.decode() if isinstance(follower_id, bytes) else str(follower_id)
            follower = by_id.get(fid)
            if not follower or follower.get("status") != "active":
                continue
            # Belt and braces on the owner: by_id spans every tenant, and a
            # redis ordermap entry is the other way a follower id reaches this
            # loop. Sizing another owner's account from this master's balance
            # must be impossible by construction, not by which path got here.
            if _oid and follower.get("owner_id") != _oid:
                logger.warning(
                    f"confirm-copy: follower {follower.get('name')} belongs to a "
                    f"different owner than master order {master_order_id} — skipping"
                )
                continue
            follower = dict(follower)          # per-follower, never shared
            follower["master_balance"] = _mbal
            # A deliberate zero is not a miss — but not every "skipped" leg is
            # deliberate. Only "already at target" means we looked and owed
            # nothing. The other two wear the same label while describing a
            # FAILURE: "sizing unavailable (balance ratio could not be computed)"
            # and "holds +0, not reducible by <side>" — the latter is the engine
            # itself saying "(position desync?)", which is exactly the P-BTC-78400
            # misroute above. Treating those as deliberate is why confirm-copy sat
            # out the one case it was built for.
            _leg = legs.get(fid) or {}
            if _leg.get("status") == "skipped":
                _why = str(_leg.get("reason") or "")
                if _why.startswith("already at target"):
                    continue
                logger.info(
                    f"confirm-copy: {symbol} leg for {fid} was skipped as "
                    f"'{_why}' — that is a failure, not a deliberate zero; checking"
                )
            # ESCALATION OWNS A LIVE MIRROR. If the follower's mirrored order is
            # still resting, the 5s escalation is about to cancel it and market the
            # remainder. Topping up the position gap here as well would stack:
            # confirm-copy buys the whole shortfall, then escalation markets the
            # mirror's unfilled lots on top of it. Defer — and do it BEFORE the
            # once-per-order marker below, so deferring does not burn the marker
            # and leave the leg unconfirmable.
            _fclient = await self._get_follower_client(follower)
            if _fclient is None:
                continue
            _mapped = mapping.get(follower_id)
            if isinstance(_mapped, bytes):
                _mapped = _mapped.decode()
            if _mapped and await self._order_is_live(_fclient, str(_mapped), fid):
                logger.info(
                    f"confirm-copy: {follower.get('name')}'s mirror {_mapped} on "
                    f"{symbol} is still resting — leaving it to escalation, not "
                    f"topping up on top of it"
                )
                continue
            # Once per (order, follower), whatever happens next.
            try:
                if not await self.redis.set(
                    f"confirmed:{master_order_id}:{fid}", "1", nx=True, ex=7 * 24 * 3600):
                    continue
            except Exception:
                pass
            try:
                target = self.risk_engine.calculate_follower_quantity(
                    master_filled, ref_price, follower, round_up=True)
                if int(target) < 1:
                    logger.warning(
                        f"confirm-copy: cannot size {symbol} for "
                        f"{follower.get('name')} (master filled {master_filled:.0f}, "
                        f"master_balance {_mbal}) — leaving it to the reconciler"
                    )
                    continue
                client = _fclient
                # ONE WRITER PER LEG. This top-up is an OPEN (not reduce_only),
                # and it used to run with no leg lock — beside the reconciler's
                # OPEN/TOPUP and any live copy on the same leg, each sizing off
                # a position the other was about to change. Take the leg like
                # every other writer, and read the position fresh inside it.
                _lk = str((event or {}).get("master_account_id") or (event or {}).get("owner_id") or "")
                held = msz = pos_target = short = 0
                async with leg_locks.hold(_lk, symbol, "confirm",
                                          timeout=leg_locks.LIVE_ACQUIRE_TIMEOUT) as _got:
                    if not _got:
                        continue          # someone is acting on this leg; the reconciler follows up
                    _live = await self._live_signed_fresh(client, symbol)
                    if _live is None:
                        continue          # unreadable — never open on an unknown
                    held = int(abs(float(_live)))
                    msz = await self._master_position_size(master_row, symbol, fresh=True)
                    if msz is None:
                        continue
                    pos_target = self.risk_engine.calculate_follower_quantity(
                        abs(float(msz)), ref_price, follower, round_up=True, min_one=False)
                    # The gap this order left, never more than the gap the POSITION has.
                    short = min(int(target) - self._legs_filled(legs, fid),
                                int(pos_target) - held)
                    if short < 1 or short < _size_deadband(target):
                        continue
                    side = (event.get("side") or "").lower()
                    await client.place_order(
                        symbol=symbol, side=side, size=int(short),
                        order_type="market_order", reduce_only=False,
                    )
                logger.info(
                    f"confirm-copy: {follower.get('name')} was short {short} on {symbol} "
                    f"for master order {master_order_id} (master filled {master_filled:.0f} "
                    f"-> target {int(target)}, follower held {held} of position target "
                    f"{int(pos_target)}) — corrected at market"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, fid, status="filled", qty=int(short),
                    reason="confirm-copy correction",
                )
                asyncio.create_task(tg.notify_correction(
                    # pos_target, NOT target. The alert prints "held X -> Y" as a
                    # before-and-after of the POSITION, and `target` is this one
                    # order's share of it. Pairing them read as a reduction when
                    # the follower had in fact been topped up: on 2026-11-17 a
                    # correction that took the position from 1791 to 2926 was
                    # announced as "held 1791 -> 1135", 1135 being the lots just
                    # added. Harmless only while held is 0, which is why it
                    # survived — every other alert that morning started from a
                    # follower holding nothing.
                    follower.get("name"), symbol, "CONFIRM-COPY", int(short),
                    held=held, target=int(pos_target), master=msz,
                    why=(f"master order {master_order_id} filled "
                         f"{master_filled:.0f}; follower was short {short}"),
                ))
            except Exception as e:
                body = getattr(getattr(e, "response", None), "text", "")
                logger.error(
                    f"confirm-copy failed for {follower.get('name')} {symbol} "
                    f"(master order {master_order_id}): {e} {body}"
                )

    @staticmethod
    def _legs_filled(legs: dict, follower_id: str) -> int:
        """Lots this follower is RECORDED as having filled for one master order."""
        leg = legs.get(follower_id) or {}
        if leg.get("status") != "filled":
            return 0
        try:
            return int(float(leg.get("qty") or 0))
        except (TypeError, ValueError):
            return 0

    async def _mark_hands_off(self, event: dict, master_order_id: str, reason: str) -> None:
        """Flag every active follower's leg on this symbol as DO-NOTHING.

        Raised when the master's SL/TP triggers. From that instant the master is
        flat while the follower still holds — which is indistinguishable, from
        positions alone, from an orphan the reconciler should close. It must NOT
        be closed: the follower has its own jittered stop at a slightly different
        price, and that is what should close the position.

        The mark is cleared once the episode is genuinely over — the follower goes
        flat (its stop fired) or the master re-enters the symbol."""
        symbol = event.get("symbol")
        if not symbol:
            return
        try:
            # Scope to THIS MASTER's followers — owner_id was enough while an
            # owner had one master; with several groups it would reach into the
            # other groups' accounts.
            fq = self.db.table("accounts").select("id").eq("is_master", False).eq("status", "active")
            if event.get("master_account_id"):
                fq = fq.eq("master_id", event["master_account_id"])
            elif event.get("owner_id"):
                fq = fq.eq("owner_id", event["owner_id"])
            followers = fq.execute().data or []
        except Exception as e:
            logger.warning(f"hands-off: could not load followers for {symbol}: {e}")
            return
        for f in followers:
            await ledger.mark_hands_off(
                self.redis, event.get("owner_id"), f["id"], symbol, reason,
                master_order_id=master_order_id,
            )
        logger.info(
            f"hands-off: {symbol} marked for {len(followers)} follower(s) — {reason}; "
            f"their own stops will close these legs, reconciler will not touch them"
        )
        # Deliberately NOT sent to Telegram. This is routine, expected behaviour on
        # every master SL/TP trigger, so alerting on it would be constant noise and
        # would bury the notifications that need acting on. The log line above is
        # the record. (Prathav, 2026-08-03)

    async def _escalate_after_master_fill(self, event: dict, master_order_id: str) -> None:
        """The master's resting limit just FILLED. Give each follower's mirrored
        limit ESCALATE_WAIT_SEC to fill at the same price, then force the remainder
        to market.

        This is the correct trigger for the desk rule "limit, 5s, then market".
        The clock starts when the MASTER is filled, not when we place: a master can
        rest a limit for hours, and marketing the follower during that wait would
        put it in or out ahead of the master. Placement-time escalation now defers
        to this (see _escalate_unfilled_limit).

        Without it, a master limit that fills while the follower's mirror sits
        behind it in the queue leaves the follower silently un-copied — how
        C-BTC-67200 ended up holding a position the master had exited."""
        symbol = event.get("symbol")
        try:
            mapping = await self.redis.hgetall(f"ordermap:{master_order_id}")
        except Exception as e:
            logger.warning(f"master_filled: could not read order map for {master_order_id}: {e}")
            return
        if not mapping:
            return  # nothing mirrored for this order (or already cleaned up)

        # ONE read for the master AND every follower in the mapping. The loop
        # below used to issue a query PER FOLLOWER on top of this one, all of them
        # blocking the event loop — see _read_accounts.
        #
        # Read unscoped and filtered here because the two original queries scoped
        # differently: the master was owner-scoped, the per-follower lookup was by
        # id with no scope at all. Reading everything reproduces both exactly.
        accounts = await self._read_accounts()
        by_id = {a.get("id"): a for a in (accounts or []) if a.get("id")}
        # The master that filled — not the owner's first master (see _event_master).
        master_row = self._event_master(accounts, event)
        if master_row is None:
            logger.info(f"escalation: master for {master_order_id} is no longer a master — not acting")
            return
        # The follower rows below are read FRESH from the DB, so they carry no
        # master_balance — and auto_ratio divides by it. Without this the ratio was
        # unreadable in the escalation path, _follower_close_qty returned None, and
        # the size cap silently vanished (2026-08-04, P-BTC-63000-040826: marketed
        # 7 then 9 lots against a target of 2, flattening the follower).
        master_balance = 0.0
        if master_row:
            master_balance = float(
                master_row.get("allocated_balance") or master_row.get("balance")
                or master_row.get("available_margin") or 0.0
            )
        # Same fallback as the other three paths: a transient 0 here made the
        # escalation size cap vanish once already (see the note above), so use the
        # last known good balance rather than sizing on nothing.
        master_balance = self._master_balance_or_last(master_balance, master_row)

        for follower_id, follower_order_id in mapping.items():
            try:
                follower = by_id.get(follower_id)
                if not follower:
                    continue
                follower = dict(follower)   # per-follower master_balance, not shared
                follower["master_balance"] = master_balance
                client = await self._get_follower_client(follower)
                if not client:
                    continue
                # Size the escalation from the FOLLOWER's own order, never the
                # master's — the master's 3000 lots are the follower's 30, and
                # marketing the master's size would blow the follower up.
                fo = await self._safe_get_order(client, follower_order_id)
                if not fo or self._order_done(fo):
                    continue  # already filled or gone — nothing to force
                fqty = int(float(fo.get("size") or 0))
                if fqty < 1:
                    continue
                logger.info(
                    f"Master fill on {symbol}: giving {follower.get('name')}'s mirror "
                    f"{follower_order_id} ({fqty} lots) {ESCALATE_WAIT_SEC}s to fill "
                    f"before forcing market"
                )
                # master_order_id deliberately omitted — we already KNOW it filled,
                # so the "is the master still resting?" guard must not re-check it.
                asyncio.create_task(self._escalate_unfilled_limit(
                    follower, client, follower_order_id, fo.get("product_id") or event.get("product_id"),
                    symbol, fo.get("side") or event.get("side"), fqty,
                    bool(fo.get("reduce_only")), master_row,
                    event.get("limit_price"),
                ))
            except Exception as e:
                logger.warning(f"master_filled: escalation setup failed for {follower_id}: {e}")

    async def _reconcile_follower_holdings(
            self, *, client, fol, fid, fpos, resting, resting_plain,
            master_map, master_row, _mkey, now, master_fresh_ts, _stuck_detail,
            current_close, current_hold, current_topup, current_trim):
        """Legs the FOLLOWER holds: trim, close, cover or deliberately hold.

        Lifted out of _reconcile_positions unchanged — same statements, same
        names, one indent level shallower. The parameters are spelled exactly
        as the locals they replace so the body is a MOVE and not a rewrite;
        this is the reconciler's hot path and the safety net under every live
        copy, and the diff has to be readable as "nothing changed". The four
        current_* sets are the pass-level candidate lists the escalation sweep
        reads afterwards, and are mutated in place exactly as before.

        See _reconcile_master_holdings for why these moved out at all.

        Every break and continue in here binds to this loop, and there is no
        return or yield, so moving it cannot change control flow.
        """
        for sym, fsz in list(fpos.items()):
            # PER-SYMBOL ISOLATION. Every correction for this
            # follower used to sit inside ONE try/except, so the
            # first symbol that raised cancelled the rest -- and
            # the OPEN pass below it as well. On 2026-11-19 an
            # UnboundLocalError on one leg abandoned four
            # unmatched, unprotected positions for twelve
            # consecutive passes. One bad leg now costs that leg.
            try:
                msz = master_map.get(sym, (0, None, None))[0]
                same_side = (fsz > 0 and msz > 0) or (fsz < 0 and msz < 0)
                if same_side:
                    # Right side — but is it the right SIZE? An exit the follower
                    # didn't complete leaves it over-exposed on the CORRECT side,
                    # which a side-only comparison cannot see. On
                    # C-BTC-67200-300726 (2026-07-29) the master's exit limit
                    # half-filled while the follower's mirrored copy filled
                    # nothing, so the follower held 30 against a target of 15 for
                    # hours and every check said "both short, fine".
                    #
                    # The target uses round_up=True — the same rounding the OPEN
                    # path used to size the position — so ordinary ceil/floor
                    # rounding can never masquerade as over-exposure and trigger
                    # a spurious trim. Only a genuinely missed reduction shows up.
                    # A plain resting order on this symbol USED to skip the trim
                    # outright ("a close is in flight, don't race it"). That was
                    # the flaw that would have missed 67200 entirely: the
                    # follower's mirrored exit sat there unfilled for 2.5h, so the
                    # guard suppressed the fix for the whole incident. It can't
                    # tell "in flight" from "stuck".
                    #
                    # Split the two cases by what the order would DO (derived from
                    # the side, not the reduce_only flag, which the exchange
                    # doesn't always set):
                    #   • anything that would ADD to the position -> genuinely
                    #     unsettled (the follower may be building) -> skip.
                    #   • only reducing orders -> a stuck close. Cancel them, then
                    #     trim. Cancelling FIRST matters: leaving a reduce-only
                    #     order resting while we market the excess would double-
                    #     close the follower if it later filled.
                    stuck_closes = []
                    adding = False
                    for o in resting_plain.get(sym, []):
                        oside = (o.get("side") or "").lower()
                        reduces = (oside == "buy" and fsz < 0) or (oside == "sell" and fsz > 0)
                        if reduces:
                            stuck_closes.append(o)
                        else:
                            adding = True
                    if adding:
                        continue  # position still being built — size not settled
                    held = int(abs(fsz))
                    _m = master_map.get(sym, (0, None, None))
                    mark, mentry = _m[1], _m[2]
                    target = self.risk_engine.calculate_follower_quantity(
                        abs(msz), float(mark) if mark else 0.0, fol, round_up=True
                    )
                    # A zero target while the master still HOLDS means the ratio
                    # could not be computed (balance read as 0) — NOT that the
                    # follower should be flat. Trimming on it would close the
                    # entire position. Never act on an unavailable ratio.
                    if int(target) < 1:
                        logger.warning(
                            f"reconcile: sizing unavailable for {fol.get('name')} on {sym} "
                            f"(master {msz:+.0f}, holds {held}) — leaving it alone this pass"
                        )
                        continue
                    excess = held - int(target)
                    # Deadband: the target moves with a live balance ratio, so a
                    # 1-lot difference on a 30-lot leg is noise, not a miss.
                    # Acting on it churns (trim 1, top-up 1, repeat) — see
                    # RECON_SIZE_TOLERANCE_PCT.
                    if abs(excess) < _size_deadband(target):
                        continue
                    # Don't act while the master is still trading this symbol —
                    # its size is moving and any diff we see is transient.
                    if master_fresh_ts is None:
                        master_fresh_ts = await self._master_recent_fill_ts(master_row)
                    last_fill = master_fresh_ts.get(sym)
                    if last_fill is not None and (now - last_fill) < TRIM_SETTLE_SEC:
                        continue

                    # ---- UNDER-exposed: the follower holds LESS than its share.
                    # Nothing used to handle this at all — the open path only fires
                    # when the follower is completely FLAT, so a partially-filled or
                    # partially-missed entry stayed short of target indefinitely
                    # (2026-07-30 audit: 4 symbols, all under). Top up the shortfall,
                    # subject to the same price guard as a stale recovery since this
                    # is ADDING exposure at today's price.
                    if excess <= -1:
                        short_by = -excess
                        # NEVER add while the master is unwinding this symbol.
                        # Peak check first: it has no expiry, so it holds for as
                        # long as the master stays below its high-water mark. The
                        # time window alone let a top-up through 45s after it
                        # expired, mid-unwind (2026-08-03, P-BTC-62600-030826).
                        peak = self._master_size_peak.get((_mkey, sym), 0.0)
                        if peak and abs(msz) < peak:
                            logger.info(
                                f"reconcile: {fol.get('name')} under-exposed on {sym} "
                                f"({held} vs {int(target)}) but master is BELOW its peak "
                                f"({abs(msz):.0f} of {peak:.0f}) — net-reduced on this leg, "
                                f"not adding. Live copy still mirrors any real re-entry."
                            )
                            continue
                        # RECENCY, not price. We copy recent entries and sit out
                        # stale ones; a late entry at a moved price is worse than
                        # not having the trade (the same rule FRESH_ENTRY_SEC
                        # already states for the live copy path). This replaced a
                        # price-drift test that decided it on abs(mark - entry),
                        # which refused a move in our FAVOUR exactly as hard as
                        # one against us: 2026-09-01 20:24 on P-BTC-75200-020926
                        # the master was SHORT at 18.0162, the mark ran to 22.8,
                        # and five passes refused at 23.6-27.8% — the follower
                        # would have opened that short ~25% BETTER than the master
                        # got, and instead sat 19 lots short of target 23 for
                        # 2m21s. (desk call, Prathav 2026-09-02: drop drift, copy
                        # recent trades only, no stale entries.)
                        #
                        # Still alerts when it declines, so an abandoned leg is
                        # visible rather than silent — the failure mode of the
                        # age-only gate this restores (2026-07-30: 5 missing legs,
                        # the oldest 3.8h, skipped every 15s forever).
                        fresh = (last_fill is not None
                                 and (now - last_fill) <= FRESH_ENTRY_SEC)
                        if not fresh:
                            age_txt = (f"{now - last_fill:.0f}s ago" if last_fill
                                       else "no recent fill")
                            logger.info(
                                f"reconcile: {fol.get('name')} under-exposed on {sym} "
                                f"({held} vs target {int(target)}) but the master last "
                                f"filled it {age_txt} — stale, NOT topping up"
                            )
                            asyncio.create_task(tg.notify_fail(
                                fol.get("name"), sym, "topup", short_by,
                                f"master's entry is stale ({age_txt}) — left short",
                                key=f"stale:{fid}:{sym}", window=tg.ONCE_WINDOW,
                            ))
                            self._recon_open_ts[(fid, sym)] = now
                            continue
                        # TWO independent observations before adding exposure —
                        # kept deliberately: a just-filled mirror whose position
                        # has not shown in get_positions yet looks exactly like a
                        # shortfall, and acting on one pass is how this engine
                        # produced duplicate positions.
                        #
                        # But the key used to include short_by, so the shortfall
                        # had to be byte-identical on both passes. The target
                        # comes from a LIVE balance ratio that wobbles a lot or
                        # two between passes (2026-08-03: the same unchanged
                        # positions read "expected 22" then "expected 30"), so a
                        # real miss could restart confirmation indefinitely — and
                        # the faster the loop, the more often that happens. Keyed
                        # on (follower, symbol) it latches reliably, and we act on
                        # the SMALLER of the two observed shortfalls so a wobble
                        # can only ever under-open, never overshoot.
                        ukey = (fid, sym)
                        current_topup[ukey] = short_by
                        _stuck_detail[("topup", fid, sym)] = (
                            fol.get("name"), held, int(target), msz)
                        prev_short = self._recon_topup_prev.get(_mkey, {}).get(ukey)
                        if prev_short is None:
                            logger.info(
                                f"reconcile: {fol.get('name')} under-exposed on {sym} — holds "
                                f"{held}, target {int(target)} (short {short_by}) — confirming "
                                f"next pass before topping up"
                            )
                            continue
                        short_by = min(int(short_by), int(prev_short))
                        if short_by < 1:
                            continue
                        if now - self._recon_open_ts.get((fid, sym), 0) < self._RECON_OPEN_DEBOUNCE:
                            continue
                        self._recon_open_ts[(fid, sym)] = now
                        side = "buy" if fsz > 0 else "sell"
                        try:
                            # One leg, one writer. The live mirror holds this same lock while
                            # it places; without it both paths can act on this leg at once,
                            # which is what the two-pass rule and the last look were left to
                            # guess around. Narrow on purpose: the pass holds nothing between
                            # legs, so a sweep never blocks the mirror on other symbols.
                            async with leg_locks.hold(_mkey, sym, "topup") as _got:
                                if not _got:
                                    continue
                                # LAST LOOK, and this is the one that matters
                                # most: a top-up ADDS, so reduce_only is not
                                # there to cap it. Sized against a leg that
                                # has already filled, it opens exposure
                                # nobody asked for.
                                _fresh = await self._live_signed_fresh(client, sym)
                                short_by = self._still_worth_acting(
                                    short_by, _fresh, fsz, target=target, adding=True)
                                if short_by < 1:
                                    logger.info(
                                        f"reconcile: not topping up {fol.get('name')} {sym} "
                                        f"after all — the leg moved while we decided "
                                        f"(now {_fresh})"
                                    )
                                    continue
                                await client.place_order(
                                    symbol=sym, side=side, size=int(short_by),
                                    order_type="market_order", reduce_only=False,
                                )
                            logger.info(
                                f"reconcile: TOPPED UP {fol.get('name')} {sym} by {short_by} "
                                f"({held} -> {int(target)}, master {msz:+.0f}, master "
                                f"filled {now - last_fill:.0f}s ago)"
                            )
                            # Episode over: re-arm both keys so the NEXT
                            # shortfall on this leg alerts instead of being
                            # swallowed by the once-per-episode window.
                            asyncio.create_task(tg.clear_alert(f"topup:{fid}:{sym}"))
                            asyncio.create_task(tg.clear_alert(f"stale:{fid}:{sym}"))
                            asyncio.create_task(tg.notify_correction(
                                fol.get("name"), sym, "TOPPED UP", int(short_by),
                                held=held, target=int(target), master=int(msz),
                                why="the live copy left this leg short — a mirror "
                                    "was missed, skipped or under-filled"))
                        except Exception as e:
                            body = getattr(getattr(e, "response", None), "text", "")
                            logger.warning(f"reconcile top-up failed for {fol.get('name')} {sym}: {e} {body}")
                            asyncio.create_task(tg.notify_fail(
                                fol.get("name"), sym, side, int(short_by), _short_reason(e, body),
                                key=f"topup:{fid}:{sym}", window=tg.ONCE_WINDOW,
                            ))
                        continue

                    # ---- OVER-exposed: an exit the follower didn't complete.
                    #
                    # Not while the master is still WORKING an order here. His
                    # exit fills in pieces, so his position drops before ours
                    # does, and trimming against each piece markets the
                    # difference again and again: 2026-09-21, one 2400-lot cover
                    # on P-BTC-79600 produced FIVE market trims in eleven minutes
                    # (27 -> 21 -> 18 -> 13 -> 11 -> 4), paying the spread every
                    # time, while our mirrored exit sat behind his in the queue
                    # and never got the chance to fill at his price.
                    #
                    # Both proper resolutions already exist and both key off HIS
                    # order reaching a terminal state:
                    #   he fills   -> _escalate_after_master_fill gives our mirror
                    #                 ESCALATE_WAIT_SEC at his price, then markets
                    #                 the remainder.
                    #   he cancels -> _settle_exit_after_cancel markets the gap at
                    #                 once ("the master just abandoned that price").
                    # The reconciler was cutting across both by acting while his
                    # order was still live.
                    #
                    # Held with NO magnitude cap and NO time limit (desk call,
                    # Prathav 2026-09-25): the drift while he unwinds is accepted
                    # in exchange for matching his price. On the 21 Sep episode
                    # that means holding at 27 against a falling target for ~11
                    # minutes, ending ~575% over, then settling in one step when
                    # his order terminates.
                    #
                    # An UNREADABLE book is not permission to trim — same rule as
                    # everywhere else in this engine.
                    working = await self._master_working_reducer(master_row, sym, msz)
                    if working is None:
                        logger.warning(
                            f"reconcile: {fol.get('name')} over-exposed on {sym} but the "
                            f"master's order book is unreadable — not trimming on an unknown"
                        )
                        continue
                    if working:
                        logger.info(
                            f"reconcile: {fol.get('name')} over-exposed on {sym} — holds "
                            f"{held}, target {int(target)} for master {msz:+.0f} "
                            f"(excess {excess}) — but the master is still WORKING an order "
                            f"here; his fill or cancel settles it, not a trim"
                        )
                        # Deliberate, and now VISIBLE. The decision not to
                        # trim stands; what changes is that a hold lasting
                        # longer than a normal correction says so, through
                        # the same threshold and throttle every other
                        # unsettled discrepancy uses.
                        current_hold.add((fid, sym))
                        _stuck_detail[("hold", fid, sym)] = (
                            fol.get("name"), held, int(target), msz)
                        continue
                    tkey = (fid, sym, excess)
                    current_trim.add(tkey)
                    _stuck_detail[("trim", fid, sym)] = (
                        fol.get("name"), held, int(target), msz)
                    if tkey not in self._recon_trim_prev.get(_mkey, set()):
                        logger.info(
                            f"reconcile: {fol.get('name')} over-exposed on {sym} — holds "
                            f"{held}, target {int(target)} for master {msz:+.0f} "
                            f"(excess {excess}) — confirming next pass before trimming"
                        )
                        continue
                    missed = await self._missed_exit_ids(fol, sym)
                    side = "sell" if fsz > 0 else "buy"
                    try:
                        # Clear any stuck reduce-only limit first, so it can't
                        # fill on top of the market close below.
                        for o in stuck_closes:
                            if await self._safe_cancel(client, o.get("id"), o.get("product_id")):
                                logger.info(
                                    f"reconcile: cancelled stuck close {o.get('id')} on {sym} "
                                    f"for {fol.get('name')} before trimming (never filled)"
                                )
                        # One leg, one writer. The live mirror holds this same lock while
                        # it places; without it both paths can act on this leg at once,
                        # which is what the two-pass rule and the last look were left to
                        # guess around. Narrow on purpose: the pass holds nothing between
                        # legs, so a sweep never blocks the mirror on other symbols.
                        async with leg_locks.hold(_mkey, sym, "trim") as _got:
                            if not _got:
                                continue
                            # LAST LOOK. `excess` was computed at the top of
                            # this pass; the master's book check, the missed-
                            # exit lookup and the cancels above are all
                            # exchange round trips since then.
                            _fresh = await self._live_signed_fresh(client, sym)
                            excess = self._still_worth_acting(
                                excess, _fresh, fsz, target=target)
                            if excess < 1:
                                logger.info(
                                    f"reconcile: not trimming {fol.get('name')} {sym} after all "
                                    f"— the leg moved while we decided (now {_fresh})"
                                )
                                continue
                            await client.place_order(
                                symbol=sym, side=side, size=int(excess),
                                order_type="market_order", reduce_only=True,
                            )
                        logger.info(
                            f"reconcile: TRIMMED {fol.get('name')} {sym} by {excess} "
                            f"({held} -> {int(target)}, master {msz:+.0f}) — missed master "
                            f"exit order(s): {missed or 'none recorded in ledger'}"
                        )
                        asyncio.create_task(tg.clear_alert(f"recon:{fol.get('id')}:{sym}"))
                        asyncio.create_task(tg.notify_correction(
                            fol.get("name"), sym, "TRIMMED", int(excess),
                            held=held, target=int(target), master=int(msz),
                            why=("the follower was over-exposed — an over-sized punch, "
                                 "a duplicate order, or a master exit that never "
                                 f"mirrored (missed: {missed or 'none in ledger'})")))
                    except Exception as e:
                        body = getattr(getattr(e, "response", None), "text", "")
                        logger.warning(f"reconcile trim failed for {fol.get('name')} {sym}: {e} {body}")
                    continue
                # Master FLAT but the follower still holds AND has its own
                # resting SL/TP: only close it if the master got flat by a
                # MANUAL close (its stop won't hit -> orphan). If the master
                # exited via SL/TP, leave it — the follower's own jittered stop
                # is at ~the same price and closes it on its own (no churn). If
                # we can't tell, leave it and retry next pass (never guess).
                # HANDS-OFF: the master's SL/TP triggered on this symbol, so it
                # is flat while the follower still holds. That is NOT an orphan —
                # the follower's own jittered stop is what should close it. Never
                # force it, regardless of how long it takes or how the master's
                # exit classifies.
                if msz == 0:
                    hoff = await ledger.is_hands_off(self.redis, fol.get("owner_id"), fid, sym)
                    if hoff:
                        logger.info(
                            f"reconcile: leaving {fol.get('name')} {sym} {fsz:+.0f} alone — "
                            f"hands-off ({hoff.get('reason')}); its own stop closes this leg"
                        )
                        continue
                if msz == 0 and sym in resting:
                    reason = await self._classify_master_exit(master_row, sym)
                    if reason != "manual":
                        # That deferral is UNBOUNDED, which is how an orphan can
                        # sit forever: for a busy (grid) master the close rolls
                        # out of the recent order-history window and classify
                        # returns "unknown" on every pass. Escape hatch — if the
                        # master hasn't filled anything on this symbol in a long
                        # while, the follower's own jittered stop was never going
                        # to fire alongside the master's either, so it IS an
                        # orphan and we stop waiting.
                        if master_fresh_ts is None:
                            master_fresh_ts = await self._master_recent_fill_ts(master_row)
                        last_fill = master_fresh_ts.get(sym)
                        if last_fill is not None and (now - last_fill) <= STALE_ORPHAN_SEC:
                            continue  # recent master exit — let the follower's
                                      # own stop have its chance first
                        age_txt = f"{now - last_fill:.0f}s ago" if last_fill else "not in recent window"
                        logger.info(
                            f"reconcile: {fol.get('name')} still holds {sym} {fsz:+.0f} behind a "
                            f"resting stop; master exit reads '{reason}' but is stale (last master "
                            f"fill {age_txt}) — treating as an orphan and closing"
                        )
                key = (fid, sym)
                current_close.add(key)
                # `held` belongs to the TRIM loop above; this loop has its own
                # size in fsz. Reading it here raised UnboundLocalError and
                # aborted the ENTIRE reconcile pass for the master — close,
                # open, trim and top-up all of it — whenever a close candidate
                # was reached before a trim candidate had set it. Live on
                # 2026-11-19 22:12-22:14 UTC, 12 passes for JD algo3.
                _stuck_detail[("close", fid, sym)] = (
                    fol.get("name"), int(abs(fsz)), 0, msz)
                if key not in self._recon_close_prev.get(_mkey, set()):
                    continue  # first sighting — confirm next pass before acting
                side = "sell" if fsz > 0 else "buy"
                try:
                    # One leg, one writer. The live mirror holds this same lock while
                    # it places; without it both paths can act on this leg at once,
                    # which is what the two-pass rule and the last look were left to
                    # guess around. Narrow on purpose: the pass holds nothing between
                    # legs, so a sweep never blocks the mirror on other symbols.
                    async with leg_locks.hold(_mkey, sym, "close") as _got:
                        if not _got:
                            continue
                        # LAST LOOK, same reason as the trim: fsz is this
                        # pass's opening read and the hands-off check, the
                        # exit classification and the stale-orphan lookup
                        # have all gone to the exchange since.
                        _fresh = await self._live_signed_fresh(client, sym)
                        _qty = self._still_worth_acting(int(abs(fsz)), _fresh, fsz)
                        if _qty < 1:
                            logger.info(
                                f"reconcile: not closing {fol.get('name')} {sym} after all "
                                f"— the leg moved while we decided (now {_fresh})"
                            )
                            continue
                        await client.place_order(
                            symbol=sym, side=side, size=_qty,
                            order_type="market_order", reduce_only=True,
                        )
                    why = "manual master close orphan" if msz == 0 else "wrong-side desync"
                    missed = await self._missed_exit_ids(fol, sym)
                    logger.info(
                        f"reconcile: closed {fol.get('name')} {sym} {fsz:+.0f} (master {msz:+.0f}) "
                        f"— {why}; missed master exit order(s): {missed or 'none recorded in ledger'}"
                    )
                    asyncio.create_task(tg.notify_correction(
                        fol.get("name"), sym, "CLOSED", int(abs(fsz)),
                        held=int(fsz), target=0, master=int(msz),
                        why=f"{why}; missed master exit order(s): "
                            f"{missed or 'none recorded in ledger'}"))
                    # Master-flat close leaves the follower's own SL/TP resting
                    # on a now-flat leg — nothing else cancels it once the
                    # master's gone, so clear it here.
                    if msz == 0:
                        await self._cancel_follower_stops(client, sym, fol.get("name"))
                except Exception as e:
                    body = getattr(getattr(e, "response", None), "text", "")
                    logger.warning(f"reconcile close failed for {fol.get('name')} {sym}: {e} {body}")
            except Exception as _leg_err:
                # SAY SO. The engine crashing where it is supposed to
                # CORRECT is the one failure nobody can see from the
                # outside: the position just stays wrong. On
                # 2026-11-19 03:42 IST this ran twelve times in two
                # minutes as a WARNING in a log, while four unmatched
                # and unprotected legs sat on the follower.
                logger.exception(
                    f"reconcile: close/trim pass failed for "
                    f"{fol.get('name')} on {sym}: {_leg_err}"
                )
                asyncio.create_task(tg.notify_fail(
                    fol.get("name"), sym, "reconcile", 0,
                    f"the close/trim check itself crashed "
                    f"({type(_leg_err).__name__}: {_leg_err}) — this leg "
                    f"was NOT corrected and will not be until this is fixed",
                    key=f"legerr:{fid}:{sym}", window=tg.ONCE_WINDOW,
                ))
                continue

        # Threaded back to the caller, not dropped. This memo is "fetched
        # once per PASS and shared across followers" (see its declaration in
        # _reconcile_positions). Extracting these loops into methods put the
        # reads on one side of a function boundary and the initialiser on the
        # other, which made it an unbound local -- the exact shape this file
        # exists to catch, and it caught it. Passing it in and handing it back
        # keeps one fetch per pass rather than one per follower per loop.
        return master_fresh_ts

    async def _reconcile_master_holdings(
            self, *, client, fol, fid, fpos, resting,
            master_map, master_row, _mkey, now, master_fresh_ts, _stuck_detail,
            current_open):
        """Legs the MASTER holds: open the follower's copy, or top it up.

        Lifted out of _reconcile_positions unchanged — same statements, same
        names, one indent level shallower. The parameters are deliberately
        spelled exactly as the locals they replace so the body is a MOVE and
        not a rewrite: this is the reconciler's hot path and the safety net
        under every live copy, so the diff needs to be readable as "nothing
        changed".

        WHY IT MOVED. _reconcile_positions had 91 locals in 871 lines, and
        CPython only flow-tracks the first 64. Past that it reports perfectly
        safe variables as possibly-unbound, so test_reconcile_unbound's guard
        — which exists to catch a real UnboundLocalError class of bug that
        took the reconciler down on 2026-11-20 — started firing on innocent
        names. Its baseline had been widened three times by 2026-11-27, each
        time making the guard a little blinder. Splitting the function is what
        actually fixes that.

        Every break and continue in here binds to this loop, and there is no
        return or yield, so moving it cannot change control flow.
        """
        for sym, (msz, mark, mentry) in master_map.items():
            # PER-SYMBOL ISOLATION. Every correction for this
            # follower used to sit inside ONE try/except, so the
            # first symbol that raised cancelled the rest -- and
            # the OPEN pass below it as well. On 2026-11-19 an
            # UnboundLocalError on one leg abandoned four
            # unmatched, unprotected positions for twelve
            # consecutive passes. One bad leg now costs that leg.
            try:
                if msz == 0 or fpos.get(sym, 0) != 0:
                    continue
                if sym in resting:
                    continue  # live copy already has a resting order here
                key = (fid, sym)
                current_open.add(key)
                # SIZE FIRST, then the alert detail. This used to read
                # `target` seven lines before computing it, borrowing
                # whatever the TRIM pass above happened to leave behind —
                # and raising UnboundLocalError when the trim pass had set
                # nothing, which killed the whole reconcile for this
                # follower. Missing-leg recovery is the one correction that
                # fires when the follower has NO position at all, so the
                # cost of losing it is a leg that never comes back.
                price = float(mark) if mark else 0.0
                target = self.risk_engine.calculate_follower_quantity(abs(msz), price, fol, round_up=True)
                _stuck_detail[("open", fid, sym)] = (
                    fol.get("name"), 0, int(target), msz)
                if key not in self._recon_open_prev.get(_mkey, set()):
                    continue  # first sighting — a just-filled mirror may not be
                              # reflected yet; confirm on the next pass (avoids a
                              # duplicate entry racing the live copy)
                if now - self._recon_open_ts.get(key, 0) < self._RECON_OPEN_DEBOUNCE:
                    continue
                if target < 1:
                    continue
                # A leg the master entered RECENTLY is recovered outright. An
                # older one used to be refused unconditionally, which meant a
                # missed entry was never recovered — the reconciler logged "SKIP
                # stale entry ... leaving follower flat" every 15s indefinitely
                # while the follower drifted further from the master (2026-07-30
                # audit: 5 missing legs, the oldest 3.8h and still being skipped).
                #
                # Age is the wrong test. What actually matters is whether the
                # price has moved away from what the master paid: judge on PRICE
                # drift instead, and when it IS too far, say so loudly rather
                # than silently doing nothing forever. (desk call, 2026-07-30)
                if master_fresh_ts is None:
                    master_fresh_ts = await self._master_recent_fill_ts(master_row)
                last_fill = master_fresh_ts.get(sym)
                is_fresh = last_fill is not None and (now - last_fill) <= FRESH_ENTRY_SEC
                if not is_fresh:
                    # A stale entry is NOT recovered. The price test that used to
                    # let one through — recover if the mark is still within
                    # SYNC_PRICE_TOLERANCE_PCT of the master's entry — is gone:
                    # it judged abs(mark - entry), so it refused favourable moves
                    # as hard as adverse ones and never priced the crossing at
                    # all. We copy recent entries and sit out the rest.
                    # (desk call, Prathav 2026-09-02: no stale entries.)
                    #
                    # This restores an age-only gate, whose known failure mode is
                    # a leg abandoned for good (2026-07-30: 5 missing legs, oldest
                    # 3.8h). So it still ALERTS every episode — the follower's
                    # book now differs from the master's and that must be visible,
                    # not silent.
                    age_txt = f"{now - last_fill:.0f}s ago" if last_fill else "no recent fill"
                    logger.info(
                        f"reconcile: NOT recovering {fol.get('name')} {sym} — master's entry "
                        f"is stale (last fill {age_txt}, fresh window "
                        f"{FRESH_ENTRY_SEC:.0f}s); leaving the follower flat on this leg"
                    )
                    # ONE message per episode, not one per pass. Cleared when the
                    # leg is finally recovered, so a later occurrence still alerts.
                    asyncio.create_task(tg.notify_fail(
                        fol.get("name"), sym, "recover", int(target),
                        f"master's entry is stale ({age_txt}) — follower left flat",
                        key=f"stale:{fid}:{sym}", window=tg.ONCE_WINDOW,
                    ))
                    self._recon_open_ts[key] = now
                    continue
                self._recon_open_ts[key] = now
                side = "buy" if msz > 0 else "sell"
                try:
                    # One leg, one writer — see the trim above. This is the
                    # correction most likely to collide: it fires when the
                    # follower is FLAT, which is exactly what a live mirror
                    # mid-place looks like.
                    open_qty = 0
                    async with leg_locks.hold(_mkey, sym, "open") as _got:
                        if not _got:
                            continue
                        # LAST LOOK, as TOPUP/TRIM/CLOSE already do. The
                        # follower was read flat at the top of the pass,
                        # and waiting for this lock means a live copy was
                        # acting on this very leg — it may have opened it
                        # meanwhile. Opening the full target on top would
                        # double the position (an open is not reduce_only,
                        # so nothing caps it).
                        _fresh = await self._live_signed_fresh(client, sym)
                        if _fresh is None:
                            continue          # unreadable — never open on an unknown
                        if _fresh == 0:
                            open_qty = int(target)
                        elif (_fresh > 0) == (msz > 0):
                            open_qty = int(target) - int(abs(_fresh))
                        else:
                            open_qty = 0      # follower on the other side; not this correction
                        if open_qty < 1:
                            logger.info(
                                f"reconcile: not opening {fol.get('name')} {sym} after all "
                                f"— the leg is there now ({_fresh:+.0f})"
                            )
                            continue
                        await client.place_order(
                            symbol=sym, side=side, size=int(open_qty),
                            order_type="market_order", reduce_only=False,
                        )
                    logger.info(f"reconcile: opened {fol.get('name')} {sym} {side} {int(open_qty)} (master {msz:+.0f}) — recovered missing leg")
                    # The live copy's row for this leg is 'failed'; the position is
                    # now correct, so stop the dashboard reporting it as a failure.
                    self._mark_recovered_in_ledger(
                        fid, sym, int(open_qty),
                        f"live copy was rejected; reconciler opened {side} "
                        f"{int(open_qty)} to match master {int(msz)}")
                    asyncio.create_task(tg.notify_correction(
                        fol.get("name"), sym, "OPENED", int(open_qty),
                        held=0, target=int(target), master=int(msz),
                        why="the follower had no leg at all — the live copy "
                            "never reached the exchange"))
                    # Episode over — let a future drift/failure on this leg
                    # alert again instead of being silently suppressed.
                    asyncio.create_task(tg.clear_alert(f"drift:{fid}:{sym}"))
                    asyncio.create_task(tg.clear_alert(f"recon:{fid}:{sym}"))
                except Exception as e:
                    body = getattr(getattr(e, "response", None), "text", "")
                    logger.warning(f"reconcile open failed for {fol.get('name')} {sym}: {e} {body}")
                    asyncio.create_task(tg.notify_fail(
                        fol.get("name"), sym, side, int(target), _short_reason(e, body),
                        key=f"recon:{fol.get('id')}:{sym}", window=tg.ONCE_WINDOW,
                    ))
            except Exception as _leg_err:
                # SAY SO. The engine crashing where it is supposed to
                # CORRECT is the one failure nobody can see from the
                # outside: the position just stays wrong. On
                # 2026-11-19 03:42 IST this ran twelve times in two
                # minutes as a WARNING in a log, while four unmatched
                # and unprotected legs sat on the follower.
                logger.exception(
                    f"reconcile: open pass failed for "
                    f"{fol.get('name')} on {sym}: {_leg_err}"
                )
                asyncio.create_task(tg.notify_fail(
                    fol.get("name"), sym, "reconcile", 0,
                    f"the open check itself crashed "
                    f"({type(_leg_err).__name__}: {_leg_err}) — this leg "
                    f"was NOT corrected and will not be until this is fixed",
                    key=f"legerr:{fid}:{sym}", window=tg.ONCE_WINDOW,
                ))
                continue

        # Threaded back to the caller, not dropped. This memo is "fetched
        # once per PASS and shared across followers" (see its declaration in
        # _reconcile_positions). Extracting these loops into methods put the
        # reads on one side of a function boundary and the initialiser on the
        # other, which made it an unbound local -- the exact shape this file
        # exists to catch, and it caught it. Passing it in and handing it back
        # keeps one fetch per pass rather than one per follower per loop.
        return master_fresh_ts

    async def _reconcile_positions(self, event: dict) -> None:
        """Every 10s: make each follower's OPEN POSITIONS match the master's,
        recovering anything the live copy missed (e.g. a WS-dropped entry).

          • Master holds a leg the follower is FLAT on -> OPEN it (market, current
            price — the master's entry moment has passed). Skipped if the follower
            already has a resting order on that symbol (live copy is on it) or if
            we opened it within the debounce window.
          • Follower holds a leg the master is FLAT on, or on the OPPOSITE side
            (a desync) -> CLOSE it (reduce-only market).
          • Follower holds the RIGHT side but MORE than its share of what the
            master still holds -> TRIM the excess (reduce-only market). This is
            the incomplete-exit case: side-only comparison saw "follower is short,
            master is short, fine" and left the follower carrying lots the master
            had already sold. Guarded so rounding, positions still being built and
            transient reads can't cause a wrong trim (see the block itself), and
            the order-ID ledger names the master exit involved. NOTE this is the
            BACKSTOP — a master that cancels its exit is settled immediately by
            _settle_exit_after_cancel; this catches the case where it never does.

        NOTE on the master-FLAT case when the follower still has its own resting
        SL/TP: whether we close depends on HOW the master got flat (see
        _classify_master_exit). If the master exited via its own SL/TP hit, we
        LEAVE the follower — its jittered stop sits at ~the same price and closes
        it on its own within seconds; force-closing would just churn. If the
        master closed MANUALLY (a market/limit close the live copy missed), the
        follower's stop is far from price and will NEVER hit, so the follower is
        an orphan we close (and we cancel its now-stale stop). A wrong-SIDE desync
        (master NOT flat) always closes, unconditionally."""
        owner_id = event.get("owner_id")
        master_map = {}
        for p in (event.get("positions") or []):
            sym = p.get("symbol")
            if sym:
                master_map[sym] = (float(p.get("size") or 0), p.get("mark"), p.get("entry"))

        # Master balance for proportional sizing of any recovery open, and the
        # master row itself so we can classify how the master closed a symbol.
        # Both roles from ONE read. This runs every 15s per master, so it was two
        # blocking round trips on a timer forever — see _read_accounts.
        # Which MASTER fired this. Events carry it now because owner_id alone
        # no longer identifies a group — one owner may run several.
        _master_acct_id = (event or {}).get("master_account_id")
        # Which bucket of two-pass state this pass owns. Falls back to the owner
        # for an event predating master_account_id — still better than sharing
        # one bucket across every master.
        _mkey = str(_master_acct_id or owner_id or "")
        accounts = await self._read_accounts(owner_id)
        if accounts is None:
            # Was the followers-query behaviour: an unreadable accounts table
            # leaves nothing safe to reconcile against.
            return
        # Scoped to the MASTER that fired this event, not merely its owner: one
        # owner may run several groups, and owner-scoping would copy this
        # master's fills into the other groups' followers.
        master_row, followers, master_balance = self._split_accounts(
            accounts, master_id=_master_acct_id)
        master_balance = self._master_balance_or_last(master_balance, master_row)

        now = time.time()

        # Which way is the master going on each symbol? A snapshot alone is not
        # enough to justify ADDING exposure: on 2026-08-02 the master was two
        # minutes into a multi-hour unwind of P-BTC-63000-030826 but still showed
        # +560, so the top-up bought a lot back 79s after the master had sold —
        # and the whole position was closed as an orphan two hours later. Any
        # observed decrease marks the symbol as REDUCING for a cooldown, during
        # which top-ups are suppressed. Trims are unaffected: reducing on a
        # snapshot is safe, adding is not.
        # Scoped to THIS master, in memory and in Redis. Keyed on the symbol
        # alone, two masters trading the same contract shared one high-water
        # mark — and the peak is what suppresses top-ups while a master sits
        # below its high.
        for _sym, _p in master_map.items():
            self._master_size_peak[(_mkey, _sym)] = await ledger.bump_peak(
                self.redis, _mkey, _sym, _p[0]
            )
        # A leg the master has fully exited starts from a clean peak next time.
        # Only this master's entries — another master's legs are not ours to
        # forget.
        for _k in [k for k in self._master_size_peak if k[0] == _mkey]:
            if _k[1] not in master_map:
                self._master_size_peak.pop(_k, None)
                await ledger.clear_peak(self.redis, _mkey, _k[1])

        current_open: set = set()   # (follower_id, sym) missing THIS pass
        current_close: set = set()  # (follower_id, sym) orphan/opposite THIS pass
        current_trim: set = set()   # (follower_id, sym, excess) over-exposed THIS pass
        current_topup: dict = {}    # {(follower_id, sym): short_by} under-exposed THIS pass
        # (follower_id, sym) over-exposed but deliberately NOT trimmed, because
        # the master is unwinding this leg himself. A desk rule, not a fault —
        # but it was completely silent, so the client saw a follower sitting
        # over its target with no explanation anywhere and reasonably assumed
        # the ratio had broken. 2026-11-20: shorts "not maintaining the ratio"
        # were four legs held under exactly this rule.
        current_hold: set = set()
        # What to SAY about each candidate if it turns out to be stuck.
        # {(kind, follower_id, sym): (name, held, target, master_size)}
        _stuck_detail: dict = {}
        # Lazily fetched once per pass (shared across followers): {sym: last master
        # fill epoch}. Gates recovery-opens so we never re-enter a stale leg.
        master_fresh_ts = None
        for fol in followers:
            fol["master_balance"] = master_balance
            fid = fol.get("id")
            client = await self._get_follower_client(fol)
            if not client:
                # keep prior candidates alive so a fetch blip doesn't reset the streak
                continue
            try:
                fpos = {}
                # STRICT, same reason as the master snapshot: an empty book
                # reads as "this follower holds nothing", which turns every leg
                # it really holds into a missing one and invites a duplicate
                # entry. The except below keeps the previous candidates alive.
                for p in await client.get_positions(strict=True):
                    s = p.get("product_symbol") or p.get("symbol")
                    sz = float(p.get("size") or 0)
                    if s and sz != 0:
                        fpos[s] = sz
                resting = set()          # symbols with ANY resting order (incl. SL/TP)
                resting_plain: dict = {}  # symbol -> [non-protective resting orders]
                # One entry per order id: Delta lists the same order under both
                # state filters, so resting_plain collected each of them twice
                # and the stuck-close branch below would try to cancel the same
                # order a second time. Harmless but noisy — the second cancel
                # logs a warning about an order that is already gone. Same
                # overlap as _live_order_ids; see the note there.
                _seen_oids = set()
                for st in ("open", "pending"):
                    try:
                        for o in await client.get_open_orders(state=st):
                            psym = o.get("product_symbol")
                            if not psym:
                                continue
                            _oid = o.get("id")
                            if _oid is not None:
                                if _oid in _seen_oids:
                                    continue
                                _seen_oids.add(_oid)
                            resting.add(psym)
                            if not o.get("stop_order_type"):
                                resting_plain.setdefault(psym, []).append(o)
                    except Exception:
                        pass

                # Release any hands-off mark whose episode is over: the follower has
                # gone flat (its own stop fired, as intended) or the master has
                # re-entered the symbol. Without this the leg would be excluded from
                # reconciliation for the full TTL.
                for sym, _p in master_map.items():
                    if _p[0]:
                        await ledger.clear_hands_off(self.redis, fol.get("owner_id"), fid, sym)
                for sym in await ledger.list_hands_off(self.redis, fol.get("owner_id"), fid):
                    if sym not in fpos:
                        logger.info(
                            f"hands-off cleared for {fol.get('name')} {sym} — follower is "
                            f"flat (its own stop did the job)"
                        )
                        await ledger.clear_hands_off(self.redis, fol.get("owner_id"), fid, sym)

                # 1) CLOSE / TRIM — follower holds a leg the master is flat on, is
                #    on the OPPOSITE side, or is on the right side at the wrong SIZE.
                # master_fresh_ts goes in and comes back: it is fetched lazily
                # ONCE PER PASS and shared across every follower, so it has to
                # survive both calls and every loop iteration.
                master_fresh_ts = await self._reconcile_follower_holdings(
                    client=client, fol=fol, fid=fid, fpos=fpos, resting=resting,
                    resting_plain=resting_plain, master_map=master_map,
                    master_row=master_row, _mkey=_mkey, now=now,
                    master_fresh_ts=master_fresh_ts, _stuck_detail=_stuck_detail,
                    current_close=current_close, current_hold=current_hold,
                    current_topup=current_topup, current_trim=current_trim)

                # 2) OPEN — master holds a leg the follower is flat on (recover miss).
                master_fresh_ts = await self._reconcile_master_holdings(
                    client=client, fol=fol, fid=fid, fpos=fpos, resting=resting,
                    master_map=master_map, master_row=master_row, _mkey=_mkey,
                    now=now, master_fresh_ts=master_fresh_ts,
                    _stuck_detail=_stuck_detail, current_open=current_open)
            except Exception as e:
                logger.warning(f"reconcile_positions error for {fol.get('name')}: {e}")

        # Remember this pass's candidates so the next pass can confirm them.
        # ── Escalate anything the reconciler has SEEN but not settled ──
        #
        # Every alert this engine sends announces something it DID. Nothing
        # announced what it failed to do, and on 2026-11-19 that cost a whole
        # day: a follower doubled to 5539 against a target of 2771, detected
        # eight seconds later, logged thirteen times over two minutes, and
        # never mentioned. The client found it himself on the exchange.
        #
        # So: remember when each discrepancy was first seen, and once one
        # outlives the normal correction time, say so. A book caught mid-flight
        # settles inside STUCK_AFTER_SEC and stays quiet; anything still wrong
        # after it means the reconciler has tried and not succeeded, which is
        # precisely when a human should look.
        _now = time.time()
        _live = set()
        # Needed to RE-READ a leg before speaking about it (see
        # _discrepancy_still_true). The follower rows are already in hand; the
        # client behind them is cached, so this costs one position read per leg
        # that is actually about to be announced.
        _fol_by_id = {f.get("id"): f for f in followers}
        for _kind, _cands in (("open", current_open), ("close", current_close),
                              ("trim", {(k[0], k[1]) for k in current_trim}),
                              ("topup", set(current_topup)),
                              ("hold", current_hold)):
            for _fid, _sym in _cands:
                _sk = (_mkey, _kind, _fid, _sym)
                _live.add(_sk)
                _since = self._recon_stuck_since.setdefault(_sk, _now)
                _age = _now - _since
                _name, _held, _target, _msz = _stuck_detail.get(
                    (_kind, _fid, _sym), (None, None, None, None))
                if not _name:
                    continue
                if _age < MISMATCH_ALERT_AFTER_SEC:
                    continue        # first sighting — may be a book mid-flight
                # LAST LOOK BEFORE SPEAKING. Everything above is this pass's
                # opening read; the pass has since made several exchange calls
                # per leg. Do not announce a gap that closed while we decided.
                _fol = _fol_by_id.get(_fid)
                if _fol is not None and not await self._discrepancy_still_true(
                        _mkey, _kind, _fol, _sym, _target):
                    continue
                self._recon_alert_names[_sk] = _name
                try:
                    # STAGE ONE, at the second sighting: it does not match, and
                    # here is what does not match. A hold gets its own wording —
                    # it is a deliberate decision, not a fault, and "mismatch,
                    # correcting it now" would be a lie about a leg we are
                    # choosing to leave alone.
                    if _kind == "hold":
                        asyncio.create_task(tg.notify_holding(
                            _name, _sym, _held, _target,
                            master=_msz, seconds=_age,
                            detail=await self._hold_reason(
                                master_row, _fol_by_id.get(_fid), _sym),
                        ))
                    else:
                        asyncio.create_task(tg.notify_mismatch(
                            _name, _sym, _MISMATCH_KIND.get(_kind, _kind),
                            follower=_held, target=_target, master=_msz,
                        ))
                except Exception as _e:
                    logger.warning(f"could not raise a mismatch alert for {_name} {_sym}: {_e}")
                # STAGE TWO, much later: it is STILL not settled. The correction
                # alert that normally follows stage one never arrived, so this is
                # the one that means a human has to look.
                if _kind == "hold" or _age < STUCK_AFTER_SEC:
                    continue
                try:
                    asyncio.create_task(tg.notify_stuck(
                        _name, _sym, _kind, _held, _target,
                        master=_msz, seconds=_age,
                    ))
                except Exception as _e:
                    logger.warning(f"could not raise a stuck alert for {_name} {_sym}: {_e}")
        # Anything that settled stops being tracked, so a later recurrence is
        # timed from scratch rather than inheriting an old clock.
        for _sk in [k for k in self._recon_stuck_since if k[0] == _mkey and k not in _live]:
            self._recon_stuck_since.pop(_sk, None)
            # Episode over — release the throttle so the NEXT occurrence of the
            # same discrepancy speaks instead of being swallowed for a week.
            _nm = self._recon_alert_names.pop(_sk, None)
            if _nm:
                if _sk[1] == "hold":
                    # A HOLD HAS ITS OWN THROTTLE and used to have no release at
                    # all, which is why it re-sent every 30 minutes for as long
                    # as the hold lasted instead of once per episode. Clearing
                    # it here makes it behave like every other alert: one
                    # message now, and a fresh one if this leg is ever held
                    # again.
                    asyncio.create_task(tg.clear_alert(f"holding:{_nm}:{_sk[3]}"))
                else:
                    asyncio.create_task(tg.notify_mismatch_cleared(
                        _nm, _sk[3], _MISMATCH_KIND.get(_sk[1], _sk[1])))

        # This master's bucket only — never the whole map.
        self._recon_open_prev[_mkey] = current_open
        self._recon_close_prev[_mkey] = current_close
        self._recon_trim_prev[_mkey] = current_trim
        self._recon_topup_prev[_mkey] = current_topup

    async def _sync_protection(self, event: dict) -> None:
        """Cancel any follower SL/TP whose master counterpart no longer exists.

        Removing a position's TP/SL on the master doesn't always emit a WS cancel
        event, so relying on _mirror_cancel alone can leave a follower's stop
        resting after the master dropped it. This reconciliation (driven by the
        listener's periodic sweep) matches by (symbol, stop_order_type), ignoring
        the jittered price: if the master holds the position but has NO protective
        order of that type, the follower's matching one is an orphan → cancel it.
        We only touch symbols the master still holds (a flat master is handled by
        the exit-close path), so we never strip protection the master still wants."""
        owner_id = event.get("owner_id")
        # Which master's bucket of two-pass state this pass owns — see
        # _prot_orphans_prev. Falls back to the owner when an older event
        # carries no master id, which is still better than one shared bucket.
        _pkey = str(event.get("master_account_id") or owner_id or "")
        # Payload is now a list of dicts (symbol + trigger detail) so we can PLACE
        # missing protection, not just cancel orphans. Older queued events used
        # [symbol, type] pairs — accept both so a deploy mid-flight can't break.
        master_prot: set = set()
        prot_detail: dict = {}
        for item in (event.get("master_protection") or []):
            if isinstance(item, dict):
                s, t = item.get("symbol"), item.get("stop_order_type")
                if s and t:
                    master_prot.add((s, t))
                    prot_detail[(s, t)] = item
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                master_prot.add((item[0], item[1]))
        master_symbols = set(event.get("master_symbols") or [])
        if not master_symbols:
            return
        try:
            # Scope to THIS MASTER's followers (see _split_accounts).
            fq = self.db.table("accounts").select("*").eq("is_master", False).eq("status", "active")
            _mid = (event or {}).get("master_account_id")
            if _mid:
                fq = fq.eq("master_id", _mid)
            elif owner_id:
                fq = fq.eq("owner_id", owner_id)
            followers = fq.execute().data or []
        except Exception as e:
            logger.error(f"sync_protection: failed to load followers: {e}")
            return
        current_orphans: set = set()
        current_missing: set = set()
        for fol in followers:
            client = await self._get_follower_client(fol)
            if not client:
                continue
            try:
                orders = []
                seen = set()
                read_ok = False
                for st in ("pending", "open"):
                    try:
                        for o in await client.get_open_orders(state=st):
                            if o.get("id") in seen:
                                continue
                            seen.add(o.get("id"))
                            orders.append(o)
                        read_ok = True
                    except Exception:
                        pass
                for o in orders:
                    stype = o.get("stop_order_type")
                    sym = o.get("product_symbol")
                    if not stype or not sym:
                        continue  # only protective (SL/TP) orders
                    if sym not in master_symbols:
                        continue  # master no longer holds this symbol — exit path handles it
                    if (sym, stype) in master_prot:
                        continue  # master still has this protection — keep it
                    # Orphan candidate: master holds the position but has no such
                    # SL/TP. Only cancel if it was ALSO an orphan last sweep, so a
                    # transient mid-edit snapshot can't trigger a wrong cancel.
                    okey = (fol.get("id"), sym, stype)
                    current_orphans.add(okey)
                    if okey not in self._prot_orphans_prev.get(_pkey, set()):
                        logger.info(f"sync_protection: {stype} on {sym} for {fol.get('name')} looks orphaned — confirming next sweep before cancelling")
                        continue
                    # CONFIRMED on a second sweep: the follower is carrying a
                    # stop the master no longer has. Both halves were silent —
                    # the mismatch AND the cancel that resolved it — so a stop
                    # could appear and disappear on a client's book with nothing
                    # said anywhere. (desk call 2026-11-20)
                    asyncio.create_task(tg.notify_mismatch(
                        fol.get("name"), sym, "stop",
                        detail=f"the follower has a {stype} the master has dropped",
                    ))
                    try:
                        await client.cancel_order(str(o.get("id")), product_id=o.get("product_id"))
                        logger.info(f"sync_protection: cancelled orphan {stype} on {sym} for {fol.get('name')} (master removed it)")
                        asyncio.create_task(tg.notify_correction(
                            fol.get("name"), sym, "CANCELLED", None,
                            why=f"orphaned {stype} — the master removed his, so the "
                                f"follower's had nothing left to mirror"))
                        asyncio.create_task(tg.notify_mismatch_cleared(
                            fol.get("name"), sym, "stop"))
                    except Exception as e:
                        logger.warning(f"sync_protection: failed to cancel {stype} on {sym} for {fol.get('name')}: {e}")
                        asyncio.create_task(tg.notify_fail(
                            fol.get("name"), sym, "cancel", 1,
                            f"could not cancel the orphaned {stype} — {_short_reason(e, '')}",
                            key=f"orphcancel:{fol.get('id')}:{sym}:{stype}",
                            window=tg.ONCE_WINDOW,
                        ))

                # ---- ADD protection the follower is MISSING. ----
                # Until now this sweep could only ever CANCEL: nothing anywhere in
                # the engine could place a stop a follower never got. Brackets are
                # excluded from the order re-mirror (reconciling them could
                # double-place), so a single failed bracket mirror left that position
                # unprotected indefinitely — 2026-07-30 audit found a follower short
                # 31 lots of C-BTC-67500-310726 with no stop at all, and another
                # holding C-BTC-65400-300726 with no TP.
                if not read_ok or not prot_detail:
                    continue  # couldn't read the follower's orders — never guess
                try:
                    fheld = {}
                    for p in await client.get_positions():
                        s = p.get("product_symbol") or p.get("symbol")
                        sz = float(p.get("size") or 0)
                        if s and sz:
                            fheld[s] = sz
                except Exception as e:
                    logger.warning(f"sync_protection: positions read failed for {fol.get('name')}: {e}")
                    continue
                have = {(o.get("product_symbol"), o.get("stop_order_type"))
                        for o in orders if o.get("stop_order_type")}
                for (sym, stype), det in prot_detail.items():
                    if sym not in fheld:
                        continue  # follower doesn't hold it — nothing to protect
                    if (sym, stype) in have:
                        continue  # already protected
                    mkey = (fol.get("id"), sym, stype)
                    current_missing.add(mkey)
                    if mkey not in self._prot_missing_prev.get(_pkey, set()):
                        logger.info(
                            f"sync_protection: {fol.get('name')} holds {sym} with no {stype} "
                            f"— confirming next sweep before placing"
                        )
                        continue
                    # CONFIRMED: the master protects this leg and the follower
                    # does not. Placing it already alerted; the GAP never did,
                    # so an unprotected follower was only ever visible once it
                    # stopped being unprotected.
                    asyncio.create_task(tg.notify_mismatch(
                        fol.get("name"), sym, "protection",
                        detail=f"the master has a {stype} on this leg and the "
                               f"follower has none",
                    ))
                    stop_price = det.get("stop_price")
                    product_id = det.get("product_id")
                    if stop_price is None or not product_id:
                        continue
                    try:
                        jittered = await self._follower_trigger(
                            client, fol, sym, float(stop_price), det.get("trigger") or "mark_price",
                            owner_id, _mid)
                        otype = det.get("order_type") or "market_order"
                        leg = {"order_type": otype, "stop_price": str(jittered)}
                        if otype == "limit_order" and det.get("limit_price") is not None:
                            leg["limit_price"] = str(det["limit_price"])
                        sl = leg if stype == "stop_loss_order" else None
                        tp = leg if stype == "take_profit_order" else None
                        resp = await client.place_bracket(
                            product_id=product_id, stop_loss=sl, take_profit=tp,
                            trigger_method=det.get("trigger") or "mark_price",
                        )
                        result = resp.get("result", resp) if isinstance(resp, dict) else {}
                        foid = (result.get(stype) or {}).get("id") if isinstance(result, dict) else None
                        moid = det.get("master_order_id")
                        if foid and moid:
                            # Map it like a live mirror would, so a later master
                            # cancel/edit of this stop can find the follower's copy.
                            await self.redis.hset(f"ordermap:{moid}", fol["id"], str(foid))
                            await self.redis.expire(f"ordermap:{moid}", 7 * 24 * 3600)
                            await ledger.record_follower_leg(
                                self.redis, moid, fol["id"], status="placed",
                                follower_order_id=foid, reason="protection restored by sweep",
                            )
                        logger.info(
                            f"sync_protection: PLACED missing {stype} on {sym} for "
                            f"{fol.get('name')} @ {jittered} (master {stop_price}, order {foid})"
                        )
                        # This is the safety net acting, exactly like a top-up or
                        # a trim, so it reads in the same format as the others
                        # rather than as a differently-shaped alert.
                        asyncio.create_task(tg.notify_correction(
                            fol.get("name"), sym, f"RESTORED {stype}", None,
                            why=(f"the follower was holding with no {stype} at all — "
                                 f"placed at {jittered} (master {stop_price})")))
                        # Protection is back, so a future loss of it alerts again.
                        asyncio.create_task(tg.clear_alert(
                            f"prot:{fol.get('id')}:{sym}:{stype}"))
                        asyncio.create_task(tg.notify_mismatch_cleared(
                            fol.get("name"), sym, "protection"))
                    except Exception as e:
                        body = getattr(getattr(e, "response", None), "text", "")
                        if _nothing_to_protect(e, body):
                            # The leg went flat between this sweep deciding it
                            # needed cover and the bracket landing. No stop is
                            # missing, because no position is there to carry one.
                            logger.info(
                                f"sync_protection: {fol.get('name')} is already flat on "
                                f"{sym} — no {stype} to place"
                            )
                        else:
                            logger.error(
                                f"sync_protection: FAILED to place {stype} on {sym} for "
                                f"{fol.get('name')}: {e} {body}"
                            )
                            asyncio.create_task(tg.notify_fail(
                                fol.get("name"), sym, stype, None, _short_reason(e, body),
                                key=f"prot:{fol.get('id')}:{sym}:{stype}", window=tg.ONCE_WINDOW,
                            ))
            except Exception as e:
                logger.warning(f"sync_protection: error for {fol.get('name')}: {e}")
        # Remember this sweep's candidates so the next sweep can confirm them.
        # This master's bucket only — never the whole map.
        self._prot_orphans_prev[_pkey] = current_orphans
        self._prot_missing_prev[_pkey] = current_missing

    async def _sync_followers_to_master_exit(self, event: dict) -> None:
        """Retired by strategy decision: we no longer force-close followers when a
        master SL/TP fills. Each follower has its own mirrored (jittered) SL/TP
        that closes its position at ~the same level; forcing a market close caused
        wasteful sell-then-buyback round-trips with bad fills in fast moves. Kept
        as a no-op so any stray 'exit' event can't reintroduce a forced close."""
        logger.debug("exit event ignored (%s) — followers close via their own jittered SL/TP", (event or {}).get("symbol"))
        return

    async def _mirror_bracket_leg(
            self, *, client, follower, event, master_order_id, symbol,
            order_type, limit_price, stop_price, stop_order_type, trigger_method,
            product_id, qty, is_bracket, is_update, owner_id, _hist_leg) -> None:
        """Mirror an SL/TP that the master attached to a POSITION (Delta's
        bracket endpoint), for one follower.

        Lifted out of _mirror_place_one unchanged. It was the cleanest block in
        there to move: it ended in a bare `return`, so it had no internal escape
        at all — the caller now does that `return` instead, and the body came
        across without a single line changed.

        WHY IT MOVED. _mirror_place_one still held 77 locals after the first
        split, and CPython only flow-tracks the first 64. Past that the compiler
        stops proving anything and test_reconcile_unbound's guard — which exists
        because an UnboundLocalError took the reconciler down for twelve
        consecutive passes on 2026-11-19 — goes blind. This block owns eleven
        locals that nothing else in the function touches.
        """
        existing_foid = await self.redis.hget(f"ordermap:{master_order_id}", follower["id"])
        # Self-heal: if this is an edit but we have no mapped follower order
        # (e.g. the bracket was created before id-tracking), find the
        # follower's matching bracket order on the exchange.
        if is_update and not existing_foid:
            try:
                orders = []
                for st in ("pending", "open"):
                    try:
                        orders += await client.get_open_orders(state=st)
                    except Exception:
                        pass
                match = next(
                    (o for o in orders
                     if str(o.get("product_id")) == str(product_id)
                     and o.get("stop_order_type") == stop_order_type),
                    None,
                )
                if match and match.get("id"):
                    existing_foid = str(match["id"])
                    await self.redis.hset(f"ordermap:{master_order_id}", follower["id"], existing_foid)
            except Exception as e:
                logger.warning(f"Bracket self-heal lookup failed for {follower['name']}: {e}")
        jittered_stop = await self._follower_trigger(
            client, follower, symbol, stop_price, trigger_method,
            owner_id, (event or {}).get('master_account_id'))
        edited = False
        if is_update and existing_foid:
            # Master EDITED the SL/TP price -> edit the follower's existing
            # bracket order rather than creating a new one (which 400s).
            try:
                resp = await client.edit_order(existing_foid, product_id=product_id, stop_price=jittered_stop, stop_trigger_method=trigger_method)
                new_id = (resp.get("result") or {}).get("id") if isinstance(resp, dict) else None
                if new_id and str(new_id) != str(existing_foid):
                    await self.redis.hset(f"ordermap:{master_order_id}", follower["id"], str(new_id))
                logger.info(f"Updated bracket {master_order_id} ({stop_order_type}) -> {follower['name']} order {new_id or existing_foid} @ {jittered_stop} (master {stop_price})")
                edited = True
            except Exception as e:
                body = getattr(getattr(e, "response", None), "text", "")
                logger.warning(f"Bracket edit failed for {follower['name']} ({e} {body}); re-placing SL/TP so the update still reflects.")
        if not edited:
            # Either a fresh bracket, or the edit failed because the
            # follower's order was gone (deleted / replaced) — (re)place it
            # so a master update always reflects on the FIRST try.
            try:
                leg = {"order_type": order_type, "stop_price": str(jittered_stop)}
                if order_type == "limit_order" and limit_price is not None:
                    leg["limit_price"] = str(limit_price)
                sl = leg if stop_order_type == "stop_loss_order" else None
                tp = leg if stop_order_type == "take_profit_order" else None
                resp = await client.place_bracket(
                    product_id=product_id, stop_loss=sl, take_profit=tp, trigger_method=trigger_method
                )
                result = resp.get("result", resp) if isinstance(resp, dict) else {}
                leg_key = "stop_loss_order" if sl else "take_profit_order"
                foid = (result.get(leg_key) or {}).get("id") if isinstance(result, dict) else None
                if foid:
                    await self.redis.hset(f"ordermap:{master_order_id}", follower["id"], str(foid))
                    await self.redis.expire(f"ordermap:{master_order_id}", 7 * 24 * 3600)
                    await ledger.record_follower_leg(
                        self.redis, master_order_id, follower["id"],
                        status="placed", follower_order_id=foid,
                    )
                    _hist_leg(follower, status="pending", requested=qty,
                              follower_order_id=foid)
                logger.info(f"Mirrored bracket {master_order_id} ({stop_order_type}, trigger={trigger_method}) -> {follower['name']}")
            except Exception as e:
                body = getattr(getattr(e, "response", None), "text", "")
                if _nothing_to_protect(e, body):
                    logger.info(
                        f"Bracket {master_order_id} for {follower['name']} on "
                        f"{symbol}: the leg is already flat — nothing to protect"
                    )
                else:
                    logger.error(f"Failed to (re)place bracket to {follower['name']}: {e} {body}")

    async def _size_entry_leg(
            self, *, client, follower, master_row, master_order_id, master_qty,
            symbol, side, ref_price, qty, reduce_only, is_protective_order,
            is_update, _hist_leg):
        """How many lots this follower should OPEN for a master entry.

        Returns the quantity, or **None meaning "skip this follower"** — the two
        bare `return` statements this block used to carry, both of which meant
        exactly that (one after closing a leg the master has left, one when the
        follower is already at target). `qty` goes in and comes back so a path
        that does not resize it returns what it was handed, which is what
        falling out of the old block did.

        Lifted out of _mirror_place_one otherwise unchanged. It owns nine locals
        — the ladder maths, the rungs, the held/target pair — that nothing else
        in that function touches, and that function was two over CPython's
        64-local flow-tracking limit. Past that limit the compiler stops proving
        bindings and test_reconcile_unbound's guard goes blind, which is the
        whole reason for splitting rather than exempting.
        """
        # FRESH, not the 3s cache. A stale book is half of the
        # double-count: the arriving order had already filled into m_pos
        # while the cached snapshot still listed it as resting.
        entry_rungs = await self._master_resting_entries(master_row, symbol, fresh=True)
        m_pos = await self._master_position_size(master_row, symbol)
        if entry_rungs is not None and m_pos is not None:
            # Inject this order as a rung ONLY if it is genuinely still
            # resting. The arriving event is normally authoritative on
            # that — the REST snapshot can lag the WS — but a STALE event
            # describes a world that has moved on, and `m_pos` already
            # contains the lots of an order that has since filled. Adding
            # it again counts the same lots twice: once as the position
            # they became, once as an order still waiting to fill.
            #
            # Observed 2026-08-27, P-BTC-74500-280826: the master's 2750
            # sell filled at 02:18:46, a 7.14s-stale "open" event arrived
            # at 02:18:49, would_hold came out at 5500 instead of 2750,
            # and the follower opened 62 lots against a target of 31. The
            # reconciler trimmed it back a minute later, so the position
            # ended right and only the round-trip cost showed.
            filled_entry = await self._master_order_settled(
                master_row, master_order_id,
                any(rid == str(master_order_id) for rid, _ in entry_rungs),
            )
            held_now = await self._follower_held(client, follower["id"], symbol)
            if filled_entry:
                # TWO MASTER ENTRIES FILLING SECONDS APART: count our copy
                # of his previous order too (see _held_plus_resting).
                held_now = await self._held_plus_resting(client, symbol, side, held_now)
            laddered, target_total, to_open, entry_rungs = self._entry_open_qty(
                filled_entry=filled_entry,
                entry_rungs=entry_rungs,
                m_pos=float(m_pos),
                held_now=held_now,
                master_order_id=master_order_id,
                # What still RESTS of this order: a part-filled order's
                # filled lots are already in m_pos (see the hint).
                master_qty=float(self.__dict__.get("_master_unfilled_hint", {}).get(str(master_order_id), master_qty)),
                target_fn=lambda lots: self.risk_engine.calculate_follower_quantity(
                    lots, ref_price, follower, round_up=True, min_one=False
                ),
            )
            if filled_entry:
                logger.info(
                    f"Filled-entry open for {follower['name']} on {symbol}: master's entry "
                    f"already filled (master holds {m_pos:.0f}), follower holds {held_now} "
                    f"-> target {target_total}, opening {laddered}"
                )
            else:
                logger.info(
                    f"Ladder open for {follower['name']} on {symbol}: rung {master_qty:.0f} of "
                    f"{sum(sz for _, sz in entry_rungs):.0f} resting (master holds {m_pos:.0f}), "
                    f"follower holds {held_now} -> target {target_total}, to open {to_open}, "
                    f"this rung {laddered} (per-rung ceil would have been {qty})"
                )
            qty = laddered
            if laddered < 1:
                # SAFETY NET for a misrouted CLOSE. This is the "place
                # opening orders" path — it can only open, so when it works
                # out that nothing needs opening it returns. But a master
                # CLOSE that gets routed here (its position already read 0
                # by the time we evaluated, so the order looked like a fresh
                # entry) lands in exactly this branch: master flat, target 0,
                # follower still holding. It logged the mismatch out loud and
                # walked away, because closing is not this path's job —
                # 2026-09-01 01:27:41 on P-BTC-78200-010926: "follower holds
                # 12 -> target 0, opening 0", then 12 lots sat in an
                # abandoned position for 6m30s.
                #
                # The routing fix in _mirror_place should stop most of these
                # arriving. This catches the rest. It must NOT close blindly:
                # if the master's SL/TP fired, the follower's own jittered
                # stop closes that leg and force-closing churns it (Prathav,
                # 2026-09-01). So ask, and act only on positive evidence of a
                # manual close; sl_tp and unknown are both left alone.
                if (filled_entry and held_now > 0 and int(target_total) == 0
                        and float(m_pos) == 0 and master_row):
                    _ek = await self._classify_master_exit(master_row, symbol)
                    if _ek == "manual":
                        logger.info(
                            f"Misrouted master close on {symbol} for "
                            f"{follower['name']}: reached the open path with "
                            f"master flat and follower holding {held_now} of "
                            f"target 0 — exit reads 'manual', closing now "
                            f"instead of waiting for the reconciler."
                        )
                        await self._close_follower_position(
                            client, symbol, follower.get("name", ""),
                        )
                        return None
                    logger.info(
                        f"Misrouted master close on {symbol} for "
                        f"{follower['name']}: master flat, follower holds "
                        f"{held_now} of target 0, but exit reads '{_ek}' — "
                        f"not force-closing; its own stop or the reconciler "
                        f"handles it."
                    )
                # A legitimate zero — the follower is already where the
                # master's book would put it. Distinguish it from the
                # "sizing unavailable" zero below, which is a failure.
                logger.info(
                    f"No open needed for {follower['name']} on {symbol}: holds "
                    f"{held_now} of target {int(target_total)}"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="skipped",
                    reason=f"already at target {int(target_total)} (holds {held_now})",
                )
                _hist_leg(follower, status="skipped", requested=0,
                          reason=f"already at target {int(target_total)} (holds {held_now})")
                return None
        return qty

    async def _mirror_place_one(
            self, *, follower, event, master_row, master_order_id, master_qty,
            master_balance, symbol, side, order_type, limit_price, stop_price,
            stop_order_type, trigger_method, product_id, reduce_only,
            is_bracket, is_protective_order, is_update, ref_price, owner_id,
            _hist_leg) -> None:
        """One follower's copy of one master order. The body of _mirror_place's
        follower loop, lifted out.

        RETURN MEANS "NEXT FOLLOWER". Every one of the eighteen `continue`
        statements in here was bound to that loop and nothing else — no inner
        loop borrowed one, there was no `break`, and the body had no `return`
        of its own — so the swap is exact rather than a reading of intent.

        WHY IT MOVED. _mirror_place was 1,098 lines holding 94 locals, and
        CPython only flow-tracks a function's first 64. Past that it stops
        proving anything and reports plainly-bound names as possibly-unbound,
        which is why test_reconcile_unbound's baseline carried eight exemptions
        for this function alone — eight blind spots on the live copy path, for
        the bug class that took the reconciler down for twelve consecutive
        passes on 2026-11-19. _reconcile_positions had the same problem and was
        split on 11-27 (871 lines / 91 locals / 22 exemptions -> 268 / 55 / 0).

        The parameters are spelled exactly as the locals they replace, so the
        body is a MOVE and the diff reads as "nothing changed" apart from those
        eighteen lines.

        ONE EXCEPTION, AND IT IS A BUG FIX. `is_update` was set once from the
        event before the loop and then reassigned INSIDE it ("is_update = True
        — take the edit path below") when that follower's mirror had been
        resized. Python scopes locals to the function, not the loop body, so
        that assignment survived into the NEXT follower: one follower being
        resized pushed every later follower of the same master down the edit
        path whether its own mirror had been resized or not. Passing it in per
        follower ends that — each one now answers for itself, which is what
        the line was always trying to say. Pinned by test_is_update_isolation.
        """
        follower["master_balance"] = master_balance
        # BOUND HERE, not inside the reduce-only branch that computes them.
        #
        # Everything below the if/elif/else close-sizing chain reads these —
        # the cover cap, and the "why is this zero" explanation — and that
        # code runs whether or not the chain did. CPython emits
        # LOAD_FAST_CHECK for exactly this, and it does NOT do so for a name
        # a loop or branch genuinely dominates, so each one was a real path
        # to UnboundLocalError, not a conservative warning.
        #
        # `reduce_only and ... and follower_held` reads the worst of them:
        # the chain is skipped when the master EDITS a resting close
        # (is_update), and `reduce_only` is true on that path, so the `and`
        # reaches an unbound name.
        #
        # The defaults are the behaviour these blocks had before the chain
        # existed: no known holding, so no cover cap; no settled master
        # exit, so the other explanation. They make the code provable
        # without hiding anything — a wrong value here changes a log line,
        # not an order.
        follower_held = 0
        master_now = 0.0
        rungs = None
        filled_exit = False
        signed = 0.0
        target = 0
        # ORDER MATTERS HERE, and it used to be the wrong way round.
        #
        # The sizing below reads the master's resting book, the master's
        # position and the follower's holdings — three exchange round trips.
        # The guard underneath then answers, from a single Redis GET, whether
        # this order is already mirrored and there is nothing to do at all.
        # Running the expensive half first meant we paid for those calls on
        # every no-op: the 30s reconcile re-pushes EVERY resting order the
        # master has, so ~8 orders x 3 calls fired every half minute purely to
        # conclude "already done".
        #
        # Those calls are not free to the events behind them. Same-symbol
        # events are serialised, Delta's rate limit is shared, and a genuinely
        # new order lands at the back of that queue. Measured 2026-08-28 on
        # C-BTC-81000-280826: the WS delivered the master's order in 0.00s and
        # the follower was still not filled for 8-10s, ~5.7s of it spent
        # inside this loop before any sizing decision was reached, while a
        # reconcile burst drained (latency climbing 0.00 -> 6.94s across one
        # burst in the same log).
        #
        # So: cheap, conclusive checks first. Nothing about WHAT gets decided
        # changes — only how much work happens before deciding it.
        place_stop_price = stop_price  # per-follower (jittered for protection)
        client = await self._get_follower_client(follower)
        if not client:
            return

        # Idempotency for resting orders: if this master order is already
        # mirrored to this follower, only act again when the master EDITED it
        # (is_update). We now mirror on order STATE (open/pending) rather than
        # the create action, so the same resting order can surface on repeated
        # WS updates and via the reconcile pass — this guard stops duplicates
        # across every path (bracket / plain limit / reduce-only close).
        # BUT verify the mapped follower order still exists: we only listen to
        # the master's WS, so a mirrored order that already filled/cancelled
        # leaves a stale map that would otherwise block re-placing forever.
        # This guard runs for EVERY event kind, updates included.
        #
        # It used to be wrapped in `if not is_update:`, on the theory that an
        # edit should reach the edit path below. But an edit whose mirror has
        # already FILLED has nothing to edit, and skipping the guard sent it
        # to edit_order() -> HTTP 400 -> the except branch -> a fresh order.
        # Observed 2026-08-26 on C-BTC-81600-270826: master order 1499233790
        # mirrored to 1499233859 (26 lots), that mirror filled at 21:12:45, an
        # `action=update` for the same master order arrived at 21:12:47, and a
        # duplicate 26-lot sell (1499234168) went out at 21:12:53. The follower
        # held 52 against a 26 target until the reconciler bought it back —
        # right position eventually, two round trips of fees to get there, and
        # ~3x the necessary turnover across the day.
        #
        # Same class as the 2026-08-04 double-exit (P-BTC-63200-040826); that
        # fix guarded this path only for non-updates, leaving the update door
        # open.
        mapped = await self.redis.hget(f"ordermap:{master_order_id}", follower["id"])
        if mapped:
            # Cheapest check first: if we already concluded this mirror is
            # done, skip without touching the exchange at all. The master
            # re-sends the same order on every WS update and reconcile pass,
            # and same-symbol events are serialised — so a REST call here
            # lengthens the queue for every event behind it (a 20s tail spike
            # on P-BTC-62800-040826, 2026-08-04, came from exactly that).
            done_key = f"mirrordone:{master_order_id}:{follower['id']}"
            if await self.redis.get(done_key):
                _hist_leg(follower, once=True, status="pending",
                          follower_order_id=mapped)
                return

            if await self._order_is_live(client, mapped, follower["id"]):
                # The mirror survived, so whatever made earlier ones vanish
                # is over. Forget the count, or an unrelated episode hours
                # later inherits it and gives up on its first try.
                try:
                    await self.redis.delete(f"vanish:{master_order_id}:{follower['id']}")
                except Exception:
                    pass
                # Still resting. A plain re-send has nothing to do; an EDIT
                # falls through to the edit path below, which is the one case
                # that may legitimately act on an already-mirrored order.
                #
                # ...except "still resting" was the ONLY question asked, and
                # it is not the only one that matters. A master who changes a
                # resting order's QUANTITY leaves it resting, so this skipped
                # and the follower went on holding the original size — for as
                # long as the order lived. The 30s reconcile re-pushes every
                # resting order, hit the same guard, and skipped too, so
                # nothing ever corrected it.
                #
                # Delta may or may not flag such an edit as action=update
                # (not observed either way in the live stream), so relying on
                # that flag is not enough on its own. Compare the master's
                # size now against what it was when this mirror was placed —
                # one Redis HGET, no exchange round trip, so the fast path
                # stays fast.
                _resized = False
                try:
                    _prev = await self.redis.hget(f"ordersize:{master_order_id}", follower["id"])
                    if _prev is not None:
                        _prev_v = _prev.decode() if isinstance(_prev, bytes) else _prev
                        _resized = abs(float(_prev_v) - float(master_qty)) > 1e-9
                except Exception as e:
                    logger.debug("ordersize compare failed for %s: %s", master_order_id, e)
                if _resized:
                    logger.info(
                        f"Master resized order {master_order_id} on {symbol} "
                        f"({_prev_v} -> {master_qty:.0f}) — updating "
                        f"{follower['name']}'s mirror {mapped}"
                    )
                    is_update = True          # take the edit path below
                elif not is_update:
                    _hist_leg(follower, once=True, status="pending",
                              follower_order_id=mapped)
                    return
            else:
                # Not resting any more — but WHY matters. A mirror that FILLED
                # has done its job and must never be re-placed; only one that was
                # cancelled without filling leaves work outstanding.
                #
                # Treating both the same double-exited a leg: a 14s-stale event
                # for master order 1451124876 was processed after the mirror had
                # already filled, the liveness check reported "gone", and a second
                # 1-lot sell went out (2026-08-04, P-BTC-63200-040826 — the master
                # exited once, the follower twice, booking the same P&L twice).
                prev = await self._safe_get_order(client, mapped)
                if not prev:
                    # _safe_get_order returns {} on ANY read failure, and an
                    # empty dict scores as "not filled" — so a hiccuped status
                    # check used to fall straight through to re-placing. Same
                    # asymmetry as _order_is_live: never risk a duplicate
                    # because a read failed. The reconciler covers a genuine
                    # gap 15s later.
                    logger.warning(
                        f"Could not read mirror {mapped} for {follower['name']} — "
                        f"not re-placing {master_order_id} on an unreadable status."
                    )
                    return
                if self._filled_size(prev) > 0 or self._order_done(prev):
                    logger.info(
                        f"Skipping re-mirror of {master_order_id} to {follower['name']}: "
                        f"mirror {mapped} already filled — nothing outstanding"
                    )
                    await self.redis.set(done_key, "1", ex=7 * 24 * 3600)
                    return
                if is_update:
                    # An edit for a mirror that is gone but never filled: there
                    # is nothing to edit, and this event describes a price
                    # change, not new exposure. Placing here is the other route
                    # by which an update becomes a duplicate position.
                    logger.info(
                        f"Update for {master_order_id}: {follower['name']}'s mirror "
                        f"{mapped} is gone without filling — nothing to edit, "
                        f"leaving it to the reconciler."
                    )
                    await self.redis.hdel(f"ordermap:{master_order_id}", follower["id"])
                    return
                # Cancelled without filling. That normally means the mirror
                # really is outstanding and should be re-placed — but not
                # forever. An order that we place and that then disappears
                # every single time is telling us something, and re-placing
                # it on a 30s loop just hides the message:
                #
                #   2026-11-19 22:19-22:21, JD algo3 on C-BTC-65000/65200 —
                #   the same rung placed five times, a fresh 3200-lot
                #   reduce-only each time, each one gone before the next
                #   sweep. Nothing filled, nothing was said, and it would
                #   have continued all session.
                #
                # The cover cap above should stop that particular case from
                # recurring. This is the backstop for every other reason an
                # order might not survive, none of which we can enumerate.
                _gone_at = await self._count_vanished(master_order_id, follower["id"])
                if _gone_at >= VANISH_GIVE_UP:
                    logger.warning(
                        f"Not re-placing {master_order_id} for {follower['name']} on "
                        f"{symbol}: placed {_gone_at} times and it vanished each time "
                        f"without filling"
                    )
                    asyncio.create_task(tg.notify_fail(
                        # The MASTER's size, not the follower's: `qty` is
                        # computed further down and is not bound yet here.
                        # Reading it was exactly the mistake that took the
                        # reconciler down on 2026-11-20.
                        follower.get("name"), symbol, side, int(master_qty or 0),
                        f"placed {_gone_at} times and the order vanished each time "
                        f"without filling — not re-placing, this needs a look",
                        key=f"vanish:{follower['id']}:{symbol}",
                        window=tg.ONCE_WINDOW,
                    ))
                    return
                await self.redis.hdel(f"ordermap:{master_order_id}", follower["id"])

        # Floor so the mirrored order quantity matches the follower's position
        # (which was also floored on open). reduce_only caps it anyway.
        qty = self.risk_engine.calculate_follower_quantity(master_qty, ref_price, follower, round_up=True)
        # An ENTRY ladder has the mirror image of the exit-ladder bug: ceiling
        # each rung on its own OVER-buys. 30 rungs of 100 lots is 30 x ceil(1.14)
        # = 60 follower lots against a proportional target of 34 — 76% over. It
        # has been invisible because the position reconciler trims it back
        # afterwards, so the cost shows up as round-trip fees and slippage
        # rather than as lasting exposure.
        #
        # Size it as one ladder: where the master will BE if every resting entry
        # fills (position + all resting entries), scaled to the follower, minus
        # what the follower already holds — then split across the rungs.
        if (not reduce_only) and (not is_protective_order) and (not is_update) and master_row:
            qty = await self._size_entry_leg(
                client=client, follower=follower, master_row=master_row,
                master_order_id=master_order_id, master_qty=master_qty,
                symbol=symbol, side=side, ref_price=ref_price, qty=qty,
                reduce_only=reduce_only, is_protective_order=is_protective_order,
                is_update=is_update, _hist_leg=_hist_leg)
            if qty is None:
                return
        if qty < 1:
            # Sizing unavailable (e.g. the master's balance read as 0, so the
            # ratio can't be computed). Skip rather than guess — the reconciler
            # picks this leg up once balances read again.
            logger.warning(
                f"Skipping mirror to {follower.get('name')} on {symbol}: "
                f"sizing unavailable for master qty {master_qty}"
            )
            await ledger.record_follower_leg(
                self.redis, master_order_id, follower["id"], status="skipped",
                reason="sizing unavailable (balance ratio could not be computed)",
            )
            _hist_leg(follower, status="skipped",
                      reason="sizing unavailable (balance ratio could not be computed)")
            return
        # Bracket SL/TP attached to a position -> use the bracket endpoint.
        if is_bracket and product_id and stop_price is not None:
            await self._mirror_bracket_leg(
                client=client, follower=follower, event=event,
                master_order_id=master_order_id, symbol=symbol,
                order_type=order_type, limit_price=limit_price,
                stop_price=stop_price, stop_order_type=stop_order_type,
                trigger_method=trigger_method, product_id=product_id, qty=qty,
                is_bracket=is_bracket, is_update=is_update, owner_id=owner_id,
                _hist_leg=_hist_leg)
            return

        # CLOSE via limit (reduce-only): REST a matching reduce-only limit on
        # the follower (same limit price) so it exits at the same level as the
        # master — rather than waiting to close reactively when the master's
        # order fills. Size = the follower's share of the master's close order
        # (min_one=False so a tiny master trim doesn't wipe a small follower),
        # CAPPED at what the follower actually holds so it can never over-close
        # or hit a "no position" reject. reduce_only also caps it exchange-side.
        # A PROTECTIVE order (SL/TP) is reduce_only too, but it is NOT a
        # close-now instruction — it's cover that should REST until triggered.
        # Running it through the close-rebalance logic below asks "how much does
        # this follower need to close right now?", and for a correctly-sized
        # follower the answer is always "nothing" — so the protection was
        # silently dropped. That is why C-BTC-65400-300726 logged
        #   "Reduce-only close ... nothing to rest (holds 1, target 1)"
        # 175 times while the follower sat there with no TP at all, and why
        # C-BTC-67500-310726 was short 31 lots with no stop (2026-07-30 audit).
        # Protection only ever got placed by accident, on the passes where the
        # follower happened to be OVER target so the rebalance returned qty >= 1.
        #
        # Size it proportionally like any other mirror, capped at what the
        # follower actually holds so the cover can't exceed the position.
        if is_protective_order and not is_update:
            try:
                held = int(abs(float(await self._position_size_signed(client, symbol))))
            except Exception:
                held = 0
            if held < 1:
                logger.info(
                    f"Protection {stop_order_type or 'stop'} for {follower['name']} on "
                    f"{symbol}: follower holds nothing to protect, skipping"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="skipped",
                    reason="no position to protect",
                )
                _hist_leg(follower, status="skipped", requested=qty,
                          reason="no position to protect")
                return
            qty = min(int(qty), held)
            # Jitter like the bracket path, so followers don't all trigger at the
            # same instant on the same price. Per-follower local — mutating the
            # shared stop_price would compound the jitter for the next follower.
            if stop_price is not None:
                place_stop_price = await self._follower_trigger(
                    client, follower, symbol, stop_price,
                    event.get("stop_trigger_method") or "mark_price",
                    owner_id, (event or {}).get('master_account_id'))

        elif reduce_only and not is_update:
            # A reduce-only order must be on the OPPOSITE side of the
            # follower's position: a buy reduces a short, a sell reduces a
            # long. If the follower is flat or on the SAME side (a position
            # desync vs the master), the order can never reduce anything and
            # Delta rejects it with a 400 — so skip instead of churning.
            try:
                signed = float(await self._position_size_signed(client, symbol))
            except Exception:
                signed = 0.0
            reduces = (side == "buy" and signed < 0) or (side == "sell" and signed > 0)
            if not reduces:
                logger.info(
                    f"Reduce-only {side} for {follower['name']} on {symbol}: follower holds "
                    f"{signed:+.0f} — not reducible by a {side}, skipping (position desync?)"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="skipped",
                    reason=f"holds {signed:+.0f}, not reducible by {side}",
                )
                _hist_leg(follower, status="skipped",
                          reason=f"holds {signed:+.0f}, not reducible by {side}")
                return
            # Size this rung as part of the master's WHOLE resting ladder, not
            # on its own.
            #
            # Sizing rungs in isolation is what dropped the follower's entire
            # exit cover on P-BTC-76800-260826 (2026-08-26). The master laddered
            # its full 350-lot position into 150 @ 90 / 100 @ 60 / 100 @ 40, and
            # each rung was sized by asking "if THIS order fills, how much should
            # the follower still hold?" — each one, alone, left the master holding
            # 200-250, whose follower share was still the 3 lots already held:
            #     rung 150 -> remaining 200 -> target 3, holds 3 -> close 0
            #     rung 100 -> remaining 250 -> target 3, holds 3 -> close 0
            #     rung 100 -> remaining 250 -> target 3, holds 3 -> close 0
            # No rung claimed anything while together they closed the master out.
            # This is the same flaw the is_protective_order branch above was fixed
            # for ("nothing to rest (holds 1, target 1)" x175 with no TP resting);
            # the plain reduce-only ladder never got that fix.
            #
            # A ladder is ONE intent, so the follower's lots are allocated across
            # it by largest remainder — the parts then sum to exactly the cover,
            # which no amount of per-rung rounding can guarantee.
            follower_held = int(abs(signed))
            master_now = await self._master_position_size(master_row, symbol, fresh=True)
            if master_now is None:
                # `or 0.0` here would be silently destructive: coverage_target
                # reads a 0 master position as "no basis to proportion" and
                # returns 0, so EVERY rung of the ladder would be skipped and the
                # follower left with no exit cover at all — the exact outcome this
                # branch exists to prevent. Leave it to the reconciler, matching
                # what _escalate_unfilled_limit does with the same unknown.
                logger.warning(
                    f"Reduce-only close for {follower['name']} on {symbol}: master position "
                    f"unreadable — deferring to the reconciler rather than sizing on a guess"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="failed",
                    reason="master position unreadable — deferred to reconciler",
                )
                _hist_leg(follower, status="failed",
                          reason="master position unreadable — deferred to reconciler")
                return
            # The master's exit order has ALREADY FILLED — there is no ladder
            # left to allocate across, so don't try.
            #
            # coverage_target() proportions the follower's lots against the
            # master's RESTING exit book. When the master's limit crosses the
            # spread and fills instantly (taker), that book is empty by the
            # time we process the event, so resting_total is 0 and
            # coverage_target correctly returns 0 — "no lots allocated to this
            # rung" — and the live copy does nothing at all. The exit then
            # falls entirely to the 15s reconciler.
            #
            # Measured 2026-08-27: five such exits in 95 minutes, and the one
            # on C-BTC-79800 at 04:32:55 was not covered until the reconciler
            # trimmed it at 04:34:14 — 80 seconds holding a leg the master had
            # already reduced.
            #
            # A filled exit needs no ladder maths: master_now is the position
            # AFTER the fill, so the follower simply belongs at its
            # proportional share of it. This is deliberately the same
            # calculation the reconciler runs, so the two cannot disagree
            # about the target and undo each other — it just runs now instead
            # of a minute later.
            # Same evidence test as the entry path, and the same FRESH read:
            # a cached book that still lists an order which has already filled
            # is what let coverage_target see a flat master and allocate 0.
            rungs = await self._master_resting_exits(master_row, symbol, fresh=True)
            filled_exit = await self._master_order_settled(
                master_row, master_order_id,
                rungs is not None and any(rid == str(master_order_id) for rid, _ in rungs),
            )
            if filled_exit:
                rungs = None

            if filled_exit:
                # No ladder maths: master_now is the position AFTER the fill,
                # so the follower simply belongs at its proportional share of
                # it. Deliberately the SAME calculation the reconciler runs, so
                # the two cannot disagree about the target and undo each other
                # — this just runs now instead of a minute later.
                target = self.risk_engine.calculate_follower_quantity(
                    abs(float(master_now)), ref_price, follower,
                    round_up=True, min_one=False,
                )
                qty = max(0, follower_held - int(target))
                # Our copies of his OTHER exits, still resting, will close
                # part of this too — counted, or two exits filling seconds
                # apart close the follower past its share (34 -> 23 -> 12
                # became 34 -> 1). The room cap below only stops it going
                # below ZERO, not below its share.
                qty = max(0, qty - int((await self._resting_same_side(client, symbol, side)) or 0))
                logger.info(
                    f"Filled-exit close for {follower['name']} on {symbol}: master's exit "
                    f"already filled (master now {master_now:+.0f}), follower holds "
                    f"{follower_held} -> target {int(target)}, closing {qty}"
                )
            elif rungs is None:
                # Order book unreadable. Fall back to the old per-order rebalance
                # rather than guessing at a ladder we cannot see — under-covering
                # is recoverable by the reconciler, over-resting is not.
                intended_remaining = max(0.0, float(master_now) - float(master_qty))
                target = self.risk_engine.calculate_follower_quantity(
                    intended_remaining, ref_price, follower, round_up=True, min_one=False
                )
                qty = min(follower_held - int(target), follower_held)
                logger.warning(
                    f"Reduce-only close for {follower['name']} on {symbol}: master order book "
                    f"unreadable, falling back to per-order sizing (qty {qty})"
                )
            else:
                # The arriving event is authoritative that this order is resting,
                # even when the snapshot predates it (3s cache, or the REST listing
                # lagging the WS event). A FILLED order never reaches here — that
                # is the branch above — so this can inject unconditionally.
                if not any(rid == str(master_order_id) for rid, _ in rungs):
                    rungs = list(rungs) + [(str(master_order_id), float(master_qty))]
                resting_total = sum(sz for _, sz in rungs)
                cover = ladder.coverage_target(follower_held, resting_total, master_now)
                alloc = ladder.allocate(rungs, cover)
                qty = int(alloc.get(str(master_order_id), 0))
                logger.info(
                    f"Ladder close for {follower['name']} on {symbol}: rung {master_qty:.0f} of "
                    f"{resting_total:.0f} resting (master holds {master_now:.0f}), follower holds "
                    f"{follower_held} -> cover {cover}, this rung {qty} "
                    f"[ladder {len(rungs)} rungs: {alloc}]"
                )
            # ROOM LEFT, not just size wanted. Everything above sizes the
            # close from the POSITION; none of it asks how much of that
            # position is already covered by resting orders. A fully covered
            # leg therefore got covered again, and the exchange threw the
            # surplus away — which looks exactly like a mirror that never
            # landed, so the next sweep placed it again. Five times on
            # C-BTC-65000/65200, 2026-11-19 22:19-22:21.
            #
            # The cap is the invariant the ladder should always have had:
            # the follower's resting cover never exceeds what it holds.
            if reduce_only and int(qty) >= 1 and follower_held:
                qty = await self._cap_close_to_room(
                    client, follower, symbol, side, int(qty),
                    int(follower_held), signed)
            # No deadband here. A deadband is right for a position REBALANCE (don't
            # churn over ratio noise), but on a ladder it re-creates the starvation
            # this replaced: every rung's fair share on a small follower is ~1 lot,
            # so a deadband would skip them all again.
            if int(qty) < 1:
                # Two different reasons for zero, and conflating them made the
                # logs unreadable: a ladder rung that legitimately claimed none
                # of the cover, versus a follower already sitting at its target
                # after the master's exit filled. Say which.
                why_zero = (
                    f"already at target {int(target)} (holds {follower_held})"
                    if filled_exit else
                    f"no lots allocated to this rung (holds {follower_held})"
                )
                logger.info(
                    f"Reduce-only close for {follower['name']} on {symbol}: {why_zero}, "
                    f"master holds {master_now:.0f}"
                )
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="skipped",
                    reason=why_zero,
                )
                _hist_leg(follower, status="skipped", reason=why_zero)
                return

        # Plain limit order: if the master EDITED it, edit the follower's
        # existing order instead of placing a duplicate.
        existing_foid = await self.redis.hget(f"ordermap:{master_order_id}", follower["id"])
        if is_update and existing_foid:
            try:
                # SIZE as well as price — but only when the master CHANGED
                # the size. Size used to be missing entirely (a master
                # resize left the follower resting the old amount); then it
                # was re-sent on EVERY edit, recomputed as "master size x
                # the ratio right now", so a price-only edit quietly resized
                # the follower whenever the ratio had drifted. 2026-11-24
                # 08:18 IST, C-BTC-63800: JD algo4 moved the price of his
                # 3000-lot close; JD algo3's 2998 copy (its whole holding)
                # became 2997, and the leftover lot had to be closed by the
                # reconciler when the close filled at 11:35. `ordersize`
                # records the master size each mirror was placed for.
                _resized = await self._master_resized(master_order_id, follower["id"], master_qty)
                resp = await client.edit_order(
                    existing_foid, product_id=product_id,
                    limit_price=limit_price,
                    size=(int(qty) if qty else None) if _resized else None,
                )
                # Delta edits can cancel-and-replace (new order id) — refresh the map.
                new_id = (resp.get("result") or {}).get("id") if isinstance(resp, dict) else None
                if new_id and str(new_id) != str(existing_foid):
                    await self.redis.hset(f"ordermap:{master_order_id}", follower["id"], str(new_id))
                # Re-stamp the master size this mirror now reflects, or the
                # resize check above would keep firing on every reconcile.
                await self.redis.hset(f"ordersize:{master_order_id}", follower["id"], str(master_qty))
                # And move the RECORDED TARGET with it. The ledger's
                # requested_quantity is what the daily report grades this
                # follower against, and it was written once at placement:
                # a master who edited his size left the report comparing
                # the follower's corrected order against a number from
                # before the edit, and calling a perfect copy wrong.
                # Dhwani, 2026-11-26, master order 1718356740 — see
                # order_history.record_leg_resize.
                if _resized and qty:
                    asyncio.create_task(oh.record_leg_resize(
                        self.db, master_order_id, follower["id"], int(qty),
                        follower_order_id=new_id or existing_foid,
                    ))
                logger.info(
                    f"Updated order {master_order_id} -> {follower['name']} order "
                    f"{new_id or existing_foid} @ {limit_price} x "
                    f"{(int(qty) if qty else '-') if _resized else 'size kept (master size unchanged)'}"
                )
                return
            except Exception as e:
                body = getattr(getattr(e, "response", None), "text", "")
                # A REJECTED EDIT IS NOT PROOF THE ORDER IS GONE. The old
                # comment here assumed it was ("the mapped one was gone") and
                # re-placed unconditionally — but Delta also rejects an edit of
                # an order that already FILLED, and re-placing then books the
                # trade twice. Observed 2026-08-26, C-BTC-81600-270826:
                # PUT /v2/orders -> 400 at 21:12:52, duplicate 26-lot sell at
                # 21:12:53. The guard above now catches this earlier; this is
                # the second line of defence, because the cost of guessing
                # wrong here is a real unwanted position.
                prev = await self._safe_get_order(client, existing_foid)
                if not prev or self._filled_size(prev) > 0 or self._order_done(prev):
                    logger.warning(
                        f"Order edit failed for {follower['name']} ({e} {body}); mirror "
                        f"{existing_foid} has already filled or is unreadable — NOT "
                        f"re-placing."
                    )
                    if prev:
                        await self.redis.set(
                            f"mirrordone:{master_order_id}:{follower['id']}",
                            "1", ex=7 * 24 * 3600,
                        )
                    return
                # The old mirror is still RESTING and unfilled — the edit
                # failed for a passing reason (429, 5xx, timeout, price band).
                # Placing a fresh order now would leave TWO resting copies,
                # and the overwritten ordermap means no later cancel clears
                # the first: the follower can end at double. Take the old
                # one out first, and re-place only if that worked.
                if not await self._safe_cancel(client, existing_foid, product_id):
                    logger.warning(
                        f"Order edit failed for {follower['name']} ({e} {body}) and the old "
                        f"mirror {existing_foid} could not be cancelled — NOT re-placing "
                        f"(it would rest twice); the order sweep retries"
                    )
                    return
                logger.warning(f"Order edit failed for {follower['name']} ({e} {body}); old mirror {existing_foid} cancelled, re-placing so the update reflects.")
                # fall through to place a fresh order

        try:
            resp = await self._place_order_with_retry(
                client,
                symbol=symbol,
                side=side,
                size=int(qty),
                order_type=order_type,
                limit_price=limit_price,
                reduce_only=reduce_only,
                stop_price=place_stop_price,
                stop_order_type=event.get("stop_order_type"),
                stop_trigger_method=event.get("stop_trigger_method"),
                client_order_id=self._mirror_cid(master_order_id),
            )
            result = resp.get("result", resp)
            follower_order_id = result.get("id")
            if follower_order_id:
                # Map master order -> this follower's order, so we can cancel/edit it later.
                # This follower's resting set just changed — drop the cache so
                # the next liveness check reads fresh.
                self._open_orders_cache.pop(follower["id"], None)
                await self.redis.hset(f"ordermap:{master_order_id}", follower["id"], str(follower_order_id))
                # What the MASTER's order was sized at when this mirror was
                # placed. One cheap Redis read later tells us whether the
                # master has since resized it — see the live-mirror guard.
                await self.redis.hset(f"ordersize:{master_order_id}", follower["id"], str(master_qty))
                await self.redis.expire(f"ordersize:{master_order_id}", 7 * 24 * 3600)
                await self.redis.expire(f"ordermap:{master_order_id}", 7 * 24 * 3600)
                await ledger.record_follower_leg(
                    self.redis, master_order_id, follower["id"], status="placed",
                    follower_order_id=follower_order_id, qty=qty,
                )
                # 'pending' until the follower's own fill stream confirms it —
                # see record_follower_fill. A resting order is placed, not done.
                _hist_leg(follower, status="pending", requested=qty,
                          follower_order_id=follower_order_id)
                logger.info(f"Mirrored order {master_order_id} -> {follower['name']} order {follower_order_id} (qty {qty})")
                # A place that came from the 30s sweep means this follower
                # was MISSING an order the master is resting — the live
                # mirror never landed. The gap-fill worked, but it only ever
                # appeared as "re-mirrored N resting limit order(s)" in a
                # log. Say both halves: what was missing, and that it is
                # now there. (desk call 2026-11-20)
                if (event or {}).get("source") == "reconcile":
                    self._announce_sweep_fill(
                        event, follower, symbol, side,
                        master_order_id, master_qty, qty)

                # Plain LIMIT order (not a stop/bracket): if it hasn't filled
                # after the wait+retry window, escalate to market so the follower
                # actually gets in — or OUT. Reduce-only closes used to be
                # excluded here on the theory that they should sit and fill at the
                # master's price. 67200 showed the flaw: the master's exit limit
                # only half-filled and was then cancelled, so the follower's
                # mirrored exit rested 2.5h, never filled, and died with the
                # master's cancel — leaving the follower holding a position the
                # master had left. Exits now escalate too ("limit wait 5s, then
                # market", to maintain relative position). The escalation body
                # already sizes a reduce-only force correctly: it re-derives how
                # much the follower still owes and cancels the stale limit if the
                # answer is nothing.
                if order_type == "limit_order" and stop_price is None and not is_bracket:
                    asyncio.create_task(self._escalate_unfilled_limit(
                        follower, client, follower_order_id, product_id, symbol,
                        side, int(qty), reduce_only, master_row, limit_price,
                        master_order_id=master_order_id,
                    ))
        except Exception as e:
            resp_obj = getattr(e, "response", None)
            body = ""
            if resp_obj is not None:
                try:
                    body = resp_obj.text
                except Exception:
                    body = ""
            logger.error(
                f"Failed to mirror order to {follower['name']} "
                f"[{symbol} {side} qty={qty} type={order_type} reduce_only={reduce_only} "
                f"limit={limit_price} stop={stop_price}]: {e} | body={body}"
            )
            await ledger.record_follower_leg(
                self.redis, master_order_id, follower["id"], status="failed",
                qty=qty, reason=_short_reason(e, body),
            )
            _hist_leg(follower, status="failed", requested=qty,
                      reason=_short_reason(e, body))
            key = f"fail:{follower['id']}:{symbol}:{side}:place"
            asyncio.create_task(tg.notify_fail(
                follower.get("name"), symbol, side, int(qty), _short_reason(e, body), key=key,
            ))

    async def _mirror_place(self, event: dict, master_order_id: str) -> None:
        symbol = event.get("symbol")
        side = event.get("side")
        master_qty = float(event.get("size") or 0)
        order_type = event.get("order_type") or "limit_order"
        limit_price = float(event["limit_price"]) if event.get("limit_price") else None
        stop_price = float(event["stop_price"]) if event.get("stop_price") else None
        reduce_only = bool(event.get("reduce_only"))
        owner_id = event.get("owner_id")
        if not symbol or not side or master_qty <= 0:
            return
        ts = event.get("ts")
        if ts:
            logger.info(f"[LATENCY] {symbol} order-mirror: {(time.time() - ts):.2f}s from master order detection to mirror start")

        # The master already cancelled this order. The event in hand is a stale
        # re-mirror from the 30s reconcile's snapshot; placing it would give the
        # follower an order with no master counterpart, which no later cancel
        # can clear. See the tombstone in _mirror_cancel.
        try:
            if await self.redis.get(f"ocancel:{master_order_id}"):
                logger.info(
                    f"Not mirroring {symbol} for master order {master_order_id} — "
                    f"the master cancelled it; this is a stale re-mirror"
                )
                return
        except Exception as e:
            logger.warning(
                f"Could not check the cancel tombstone for {master_order_id} "
                f"({e}) — mirroring anyway rather than dropping a live order"
            )


        # The active followers AND the master, in ONE read.
        #
        # These were two Supabase queries issued four lines apart — same table,
        # same owner scope, differing only in the is_master/status filter that
        # Python can apply just as well. The Supabase client is SYNCHRONOUS, so
        # every call blocks the whole event loop for its round trip (~170ms), not
        # just this event: the order consumer is one loop, so a burst of events
        # queues behind every blocking call any of them makes.
        #
        # That is what the 30s order-reconcile burst runs into. Measured live on
        # 2026-08-28, one 11-second burst issued 24 reads of `accounts`, and
        # mirror latency inside the burst climbed from 0.00s on the first event to
        # 7.64s on the last. Halving the reads halves that queue.
        #
        # Deliberately still a READ-THROUGH, not account_cache: sizing an order is
        # the one place a few seconds of balance staleness costs money, which is
        # exactly why account_cache excludes this path (see its module docstring).
        # Same rows, same freshness, same decisions — one round trip instead of
        # two. Nothing here may become a cache without solving that separately.
        #
        # asyncio.to_thread is NOT the answer either: it was shipped and reverted
        # because the Supabase client is shared process-wide and driving it from
        # pool threads corrupts it (see the order_history module docstring).
        # Which MASTER fired this. Events carry it now because owner_id alone
        # no longer identifies a group — one owner may run several.
        _master_acct_id = (event or {}).get("master_account_id")
        accounts = await self._read_accounts(owner_id)
        if accounts is None:
            # Matches the old followers-query behaviour, which was the stricter of
            # the two: without the accounts we can neither size nor address
            # anyone, so there is nothing safe to do. The 15s reconciler covers it.
            return
        # Scoped to the MASTER that fired this event, not merely its owner: one
        # owner may run several groups, and owner-scoping would copy this
        # master's fills into the other groups' followers.
        master_row, followers, master_balance = self._split_accounts(
            accounts, master_id=_master_acct_id)
        master_balance = self._master_balance_or_last(master_balance, master_row)
        if not followers:
            return

        # A STALE event describes a world that may no longer exist. It was valid when
        # detected (only open/pending orders are pushed), but if it sat in the queue
        # the master's order may since have filled or been cancelled — and mirroring
        # a RESTING order for an order that is no longer resting is never right.
        # A 14s-stale event re-mirrored master order 1451124876 after both it and the
        # follower's mirror had filled, double-exiting the leg (2026-08-04,
        # P-BTC-63200-040826). Only pay the extra REST call when the event is
        # genuinely old, so the normal sub-second path is untouched.
        if ts and (time.time() - float(ts)) > STALE_EVENT_RECHECK_SEC and master_row:
            mo = await self._safe_get_order(self._get_master_client(master_row), master_order_id)
            if mo and self._order_done(mo):
                logger.info(
                    f"Skipping stale mirror of {master_order_id} on {symbol}: master's "
                    f"order is no longer resting (event was "
                    f"{time.time() - float(ts):.1f}s old)"
                )
                return

        is_bracket = bool(event.get("is_bracket"))
        is_update = bool(event.get("is_update"))
        product_id = event.get("product_id")
        stop_order_type = event.get("stop_order_type")
        trigger_method = event.get("stop_trigger_method") or "mark_price"

        # Infer a CLOSE even when the master didn't set reduce_only: if this order
        # is on the OPPOSITE side of the master's current position, it's reducing
        # the master (a close/trim), not opening. Treat it as reduce-only so we
        # NEVER open a fresh follower position for a master close — followers then
        # only reduce their matching position (and do nothing if they hold none).
        if not reduce_only and not is_bracket and stop_price is None and master_row:
            msigned = await self._master_position_signed(master_row, symbol)
            # _infer_reduce_only only consults master_order_filled on its SECOND
            # test (master reads flat), so only that branch pays for the answer.
            #
            # It used to ask _master_order_filled — the single Redis marker that
            # 5ebba63 replaced precisely because it makes the answer depend on
            # which of two events describing the same order is processed first.
            # The routing decision was left on the old test, so the two disagreed:
            # 2026-09-01 01:27:41 on P-BTC-78200-010926 the position read 0 while
            # the marker was not yet visible, both tests returned None, the
            # master's CLOSE was routed to the ENTRY path — which can only open —
            # and 12 follower lots sat in a position the master had left until the
            # reconciler swept them 6m30s later. The entry path's own log said
            # "master's entry already filled" in the same breath, because IT asks
            # _master_order_settled and got the opposite answer.
            #
            # A zero here is ambiguous and the cache makes it worse: it means
            # EITHER the master really is flat (so this order closed the position)
            # OR the order just OPENED one and the read has not caught up. Guessing
            # "closed" sends an opening order down the reduce-only path, which finds
            # nothing to reduce and places NOTHING — 2026-09-02 05:09 IST on
            # C-BTC-79400-020926: the master's sell opened a 3000 short, the engine
            # logged "now FLAT - this order closed the position" then "not reducible
            # by a sell, skipping", and the reconciler recovered 34 lots 29s later.
            # Pointing this test at _master_order_settled (evidence, not the Redis
            # marker) made it fire more often and so made that worse: 0 recovered
            # legs in the 10h before, 7 in the 31h after.
            #
            # So resolve the zero before acting on it, in the ambiguous branch
            # only. ONE fresh read was not enough: on 2026-11-30 Delta's position
            # endpoint was still 70ms behind the fill, so the fresh read agreed
            # with the stale one and a 3300-lot ENTRY was routed down the close
            # path. _master_flat_or_lagging keeps asking for up to half a second
            # before accepting flat as the truth.
            if msigned == 0:
                msigned = await self._master_flat_or_lagging(master_row, symbol)
            # in_fresh_book=False: we have no fresh resting-book read here, so the
            # ambiguous case falls through to a single get_order on this one id.
            # Gated on msigned == 0 (never None) so the normal path — master still
            # holding — pays nothing.
            if msigned == 0:
                _settled = await self._master_order_settled(
                    master_row, master_order_id, False,
                )
            else:
                _settled = False
            why = self._infer_reduce_only(
                side, msigned, master_order_filled=_settled,
            )
            if why:
                logger.info(f"Inferred reduce-only for {symbol} {side}: {why}")
                reduce_only = True

        ref_price = limit_price or stop_price or 0.0

        # Order-ID ledger: record the master's resting order. Called again on every
        # WS update / reconcile pass for the same order — record_master_order is
        # idempotent, so that just refreshes the entry. Brackets are the master's
        # own protection, not a directional order, so they're logged as such and
        # never counted as a missed entry/exit.
        _kind = "bracket" if is_bracket else ("exit" if reduce_only else "entry")
        await ledger.record_master_order(
            self.redis, master_order_id, symbol=symbol, side=side, size=master_qty,
            price=ref_price or None, kind=_kind, owner_id=owner_id, source="order",
            ts=event.get("ts"),
        )

        # Record the master's resting order in the HISTORY tables too, not just the
        # Redis ledger. This path wrote no trades/trade_copies rows at all, which is
        # why the Trades page showed exits and almost no entries (30 of the first 53
        # trades had no follower leg on record) — the ledger knew, the history did
        # not, and the history is what anyone actually looks at.
        #
        # Fired as a task and never awaited on the hot path: the ORDER has to reach
        # the exchange fast, the row can land a moment later.
        #
        # The writes inside are made DIRECTLY from the loop, NOT via
        # asyncio.to_thread — this comment used to claim the opposite and was
        # wrong. to_thread was shipped for exactly that reason and reverted: the
        # Supabase client is shared process-wide, and driving it from pool threads
        # alongside the loop's own calls corrupts it, landing Cloudflare 400s on
        # unrelated callers (3 occurrences in five weeks became 11 in the first
        # hour). See the order_history module docstring. create_task is what keeps
        # this off the critical path; the brief loop block during the write is the
        # same cost every other Supabase call in this codebase pays.
        _hist_trade = asyncio.create_task(oh.record_order_stage(
            self.db, master_order_id, symbol=symbol, side=side, size=master_qty,
            price=ref_price or limit_price or stop_price or 0, kind=_kind,
            owner_id=owner_id,
        ))

        _hist_outcomes: list = []

        def _hist_leg(fol: dict, once: bool = False, **kw):
            """Record one follower's leg of this order, off the hot path.

            once=True writes at most one row per (order, follower) ever, guarded by
            a Redis marker. Used from the already-mirrored short-circuits: those
            fire on every 30s reconcile pass, and that fast path exists precisely
            to do no work — but without recording there, an order mirrored before
            this code existed would never get a leg at all, leaving the row
            looking like the engine never ran."""
            _hist_outcomes.append(kw.get("status"))
            async def _go():
                try:
                    if once:
                        mk = f"histleg:{master_order_id}:{fol.get('id')}"
                        if not await self.redis.set(mk, "1", nx=True, ex=7 * 24 * 3600):
                            return
                    await oh.record_leg(self.db, await _hist_trade, master_order_id, fol, **kw)
                except Exception as e:
                    logger.debug(f"history: leg not recorded for {fol.get('name')}: {e}")
            asyncio.create_task(_go())

        def _hist_rollup():
            """Roll the order-stage row up from 'processing' to a final status.

            Without this the row sat at 'processing' forever — and the Trades page
            renders anything that is not copied/partial as a red FAILED, so every
            correctly mirrored resting order read as a failure."""
            placed = sum(1 for st in _hist_outcomes if st == "pending")
            failed = sum(1 for st in _hist_outcomes if st == "failed")
            if failed and placed:
                status = "partial"
            elif failed:
                status = "failed"
            else:
                # Placed, or deliberately skipped (already at target, nothing to
                # protect): either way the order was handled.
                status = "copied"
            async def _go():
                try:
                    await oh.record_order_status(self.db, await _hist_trade, status)
                except Exception as e:
                    logger.debug(f"history: order status not recorded: {e}")
            asyncio.create_task(_go())

        # Is this the master's PROTECTION (SL/TP) rather than a directional order?
        # Decided once: it changes how the mirror is sized (cover the position, not
        # "close the difference") — see the branch in the follower loop below.
        is_protective_order = bool(stop_order_type or stop_price is not None)

        for follower in followers:
            await self._mirror_place_one(
                follower=follower, event=event, master_row=master_row,
                master_order_id=master_order_id, master_qty=master_qty,
                master_balance=master_balance, symbol=symbol, side=side,
                order_type=order_type, limit_price=limit_price,
                stop_price=stop_price, stop_order_type=stop_order_type,
                trigger_method=trigger_method, product_id=product_id,
                reduce_only=reduce_only, is_bracket=is_bracket,
                is_protective_order=is_protective_order, is_update=is_update,
                ref_price=ref_price, owner_id=owner_id, _hist_leg=_hist_leg)

        # Every follower decided — settle the order-stage row's status.
        _hist_rollup()

    @staticmethod
    def _order_done(od: dict) -> bool:
        """True if the order is fully filled/closed (nothing left to force)."""
        state = (od.get("state") or "").lower()
        unfilled = od.get("unfilled_size")
        unfilled = float(unfilled if unfilled is not None else (od.get("size") or 1))
        return state in ("closed", "filled") or unfilled <= 0

    @staticmethod
    def _filled_size(od: dict) -> int:
        fs = od.get("filled_size")
        if fs is not None:
            return int(float(fs))
        return int(float(od.get("size") or 0) - float(od.get("unfilled_size") or 0))

    @staticmethod
    def _infer_reduce_only(side: str, msigned, master_order_filled: bool):
        """Should this order be treated as a CLOSE, even though the master did
        not set reduce_only? Returns the reason to log, or None.

        Two readings, because one of them is destroyed by the very fill it
        describes.

        AGAINST THE POSITION THE MASTER HOLDS. A sell while the master is long,
        or a buy while it is short, reduces the master — so it must never open a
        fresh follower position. This is the normal case and covers every partial
        exit.

        THE POSITION IS ALREADY GONE. An exit that has ALREADY FILLED has taken
        the master to zero, so there is nothing left for the first test to read
        and a plain close gets classified as an ENTRY. The entry path cannot
        express "close": it sizes the follower at its share of a flat master,
        gets 0, and leaves the follower holding.

        Observed 2026-08-28, C-BTC-81000-280826:

            01:02:21  master's 650 sell FILLS -> master flat
            01:02:29  the "open" event for the SAME id arrives
            01:02:33  "Ladder open ... master holds 0, follower holds 8
                       -> target 0, to open 0"          <- read as an ENTRY
            01:08:51  reconciler closes the follower's 8    <- 388s later

        The follower sat in a position the master had left for six and a half
        minutes — the worst delay of the day by a factor of five, and the only
        one that left real directional risk on the book.

        If the master has filled this order AND is now flat, the order closed the
        position; whatever it was, the follower belongs at its share of zero.
        Routing it to the exit path gets exactly that, immediately, from the
        filled_exit branch.

        Deliberately narrow. A partial exit still leaves a position for the first
        test to read, and a reversal (a sell that flips long to short) leaves
        msigned non-zero — so neither is touched by the second.
        """
        if msigned is None:
            return None
        if (side == "sell" and msigned > 0) or (side == "buy" and msigned < 0):
            return (f"master holds {msigned:+.0f} (order reduces it, reduce_only "
                    f"flag was not set)")
        if msigned == 0 and master_order_filled:
            return ("master's order has filled and the master is now FLAT — "
                    "this order closed the position")
        return None

    @staticmethod
    def _entry_open_qty(*, filled_entry: bool, entry_rungs, m_pos: float, held_now: int,
                        master_order_id, master_qty: float, target_fn):
        """How many lots this ENTRY order should open on one follower.

        Returns (qty, target_total, to_open, rungs) — rungs is the master's
        resting book as it was actually reasoned about, for the log line.

        Two regimes, and conflating them is what broke the live copy:

        STILL RESTING — size the whole ladder at once. Ceiling each rung on its
        own over-buys (30 rungs of 100 lots is 30 x ceil(1.14) = 60 follower lots
        against a proportional target of 34), so we ask where the master will BE
        if every resting entry fills, scale that to the follower, subtract what it
        already holds, and split the remainder across the rungs by largest
        remainder. The arriving order is injected into that book because the REST
        snapshot lags the WS and the event is authoritative that it rests.

        ALREADY FILLED — there is no ladder to allocate across, so don't try. Its
        lots are already IN `m_pos`; injecting it as a rung as well would count
        the same lots twice (39f154e), but simply NOT injecting it leaves
        `entry_rungs` holding only what still rests — which for a taker fill is
        nothing. `ladder.allocate([], to_open)` then returns {}, this rung scores
        0, and the caller reads that as "already at target" and places NOTHING.
        The entry falls to the 15s position reconciler, which opens at MARKET.

        That is the regression seen 2026-08-27/28 — 11 times in 7.5 hours, every
        taker entry reaching the follower ~20-30s late, at market, with no resting
        order ever shown. C-BTC-83000-280826:

            22:37:55  master's 3000 sell FILLS
            22:37:56  the "open" event for the SAME id arrives
            22:37:59  "rung 3000 of 0 resting ... to open 34, this rung 0"
            22:38:22  reconciler opens 34 at market          <- 26s late

        And when the reconciler then declines, the leg never recovers at all:
        C-BTC-84000-280826 sat at 12 lots against a target of 23 for the rest of
        the session, because the price had drifted past its top-up guard.

        So a filled entry is sized on the POSITION, not on `would_hold`: the
        follower belongs at its proportional share of what now exists. That is
        deliberately the same calculation the reconciler runs, so the two cannot
        disagree about the target and undo each other — it just runs now instead
        of half a minute later. Sizing on `m_pos` also leaves any rung still
        resting where it is: we open what actually filled, never more.

        Exact mirror of the exit-side `filled_exit` branch (0e1c7e5), which
        repaired this same hole for reduce-only closes and left the entry half
        open.
        """
        rungs = list(entry_rungs)
        if not filled_entry and not any(rid == str(master_order_id) for rid, _ in rungs):
            rungs = rungs + [(str(master_order_id), float(master_qty))]

        basis = float(m_pos) if filled_entry else float(m_pos) + sum(sz for _, sz in rungs)
        target_total = int(target_fn(basis))
        to_open = max(0, target_total - int(held_now))

        if filled_entry:
            return to_open, target_total, to_open, rungs
        alloc = ladder.allocate(rungs, to_open)
        return int(alloc.get(str(master_order_id), 0)), target_total, to_open, rungs

    async def _master_order_settled(self, master_row, master_order_id, in_fresh_book) -> bool:
        """Has this master order stopped resting? Decided on EVIDENCE, in order.

        The old test was "did the listener see a fill event yet?" — one Redis
        marker. That makes the answer depend on which of two events describing the
        SAME order happens to be processed first, and the engine then races
        itself. Both anomalies of 2026-08-28 evening are that race:

          13:00:26.405  master's buy created   -> place event queued
          13:00:27.501  it FILLS               -> master holds 300
          13:00:27.700  Ladder open ... rung 300 of 300 resting (master holds 300)
                        -> target 7            <- counted the same 300 TWICE
          13:01:40      reconciler TRIMMED by 3

          16:06:35.352  master's sell created  -> place event queued
          16:06:36.036  it FILLS               -> master flat
          16:06:36.081  Ladder close ... master holds 0 -> cover 0, nothing placed
          16:07:03      reconciler closed the follower's 3   <- 27s late

        Three signals, strongest first, and only the ambiguous case costs a call:

        1. The fill marker is POSITIVE evidence of a fill. If it is set, the order
           is done — no call.
        2. Appearing in a FRESH read of the master's resting book is positive
           evidence it still rests. If it is there, it is not done — no call.
        3. Neither says anything, which is exactly the window the race lives in.
           Ask the exchange about this one order. Definitive, and rare.

        An unreadable answer at step 3 reports "still resting", preserving the
        previous behaviour rather than inventing a fill.
        """
        if await self._master_order_filled(master_order_id):
            return True
        if in_fresh_book:
            return False
        od = await self._safe_get_order(self._get_master_client(master_row), master_order_id)
        if not od:
            return False
        if self._order_done(od):
            return True
        try:
            if od.get("unfilled_size") is not None:
                _hint = self.__dict__.setdefault("_master_unfilled_hint", {})
                if len(_hint) > 512:
                    _hint.clear()
                _hint[str(master_order_id)] = abs(float(od["unfilled_size"]))
        except (TypeError, ValueError):
            pass
        if (od.get("state") or "").lower() in ("cancelled", "canceled"):
            return self._filled_size(od) > 0      # as before: a part-filled cancel is settled
        # OPEN WITH A PARTIAL FILL STILL RESTS. "filled_size > 0" used to count
        # it as settled, so the follower was sized on the filled part alone and
        # no resting copy was ever placed for the rest. 2026-11-24 07:41 IST,
        # C-BTC-62000: JD algo4's 500 buy filled 15 on arrival; JD algo3 opened
        # 15, nothing rested for the other 485, and confirm-copy bought 489 at
        # market 30s later when the rest filled.
        return False

    async def _master_order_filled(self, master_order_id) -> bool:
        """Have we SEEN this master order fill?

        Set by the listener the moment a fill event arrives, so this costs a
        Redis GET rather than an exchange round trip — which matters because it
        sits on the sizing path for every order event.

        Answers False when Redis is unreachable: that restores the previous
        behaviour (trust the event) rather than silently refusing to size, and an
        over-size is trimmed by the reconciler while a refusal leaves the follower
        with no position at all.
        """
        if not master_order_id or not self.redis:
            return False
        try:
            return bool(await self.redis.get(ledger.master_filled_key(master_order_id)))
        except Exception as e:
            logger.warning(f"Could not read master-filled marker for {master_order_id}: {e}")
            return False

    async def _safe_get_order(self, client, order_id) -> dict:
        try:
            return (await client.get_order(str(order_id))).get("result", {}) or {}
        except Exception:
            return {}

    async def _read_accounts(self, owner_id=None):
        """Every account row in ONE read, optionally scoped to an owner.

        Returns the rows, or None if the read FAILED — several callers must tell
        "there are no accounts" from "we could not look", and collapsing the two
        would make an unreadable database look like an empty one.

        Why this exists: the Supabase client is SYNCHRONOUS, so each call blocks
        the whole event loop for its round trip, and the WebSocket reader shares
        that loop. Measured on the live backend 2026-08-28: ~5.5 Supabase calls
        per second sustained, ~170ms each — roughly 0.94s of blocked loop per
        second of wall clock. Order events were then arriving up to 6.7s "stale",
        which read like exchange lag and was not: the network round trip to Delta
        from the same host is 20ms, the clock is NTP-synced and CPU load is 0.06.
        The feed was fine; we were not reading it.

        So the callers below fetch once and partition in Python rather than
        issuing a query per role — and, where they looped, per follower.

        Deliberately a READ-THROUGH, not account_cache: sizing an order is the one
        place a few seconds of balance staleness costs money, which is exactly why
        account_cache's docstring excludes this path. Same rows, same freshness,
        fewer round trips.
        """
        try:
            q = self.db.table("accounts").select("*")
            if owner_id:
                q = q.eq("owner_id", owner_id)
            return q.execute().data or []
        except Exception as e:
            logger.error(f"Failed to read accounts (owner {owner_id or '<all>'}): {e}")
            return None

    @staticmethod
    def _event_master(accounts, event):
        """The master an event came from — the one it NAMES.

        Several paths used to pick "the owner's first master", which with more
        than one group under an owner is the other group's master half the
        time, so a follower got sized against someone else's position.
        If the named account is no longer a master (demoted between the event
        and now), None: do nothing rather than borrow another group's master.
        Only an event with no master id (queued before groups existed) falls
        back to the owner's master."""
        rows = accounts or []
        mid = (event or {}).get("master_account_id")
        if mid:
            row = next((a for a in rows if str(a.get("id")) == str(mid)), None)
            return row if row and row.get("is_master") else None
        oid = (event or {}).get("owner_id")
        return next((a for a in rows if a.get("is_master")
                     and (not oid or a.get("owner_id") == oid)), None)

    @staticmethod
    def _follows(follower, master_row) -> bool:
        """True only if this follower's master IS master_row. A follower with no
        master (its master was deleted: master_id is ON DELETE SET NULL) follows
        nobody and is never traded on another master's behalf."""
        return bool(master_row) and str((follower or {}).get("master_id") or "") == str(master_row.get("id"))

    @staticmethod
    def _split_accounts(accounts, owner_id=None, master_id=None):
        """(master_row, active_followers, master_balance) from one account list.

        A GROUP IS A MASTER AND ITS OWN FOLLOWERS, and `master_id` is what says
        which. Scoping by owner alone was correct only while an owner had a
        single master; one owner may now run up to five independent groups, and
        owner-scoping would hand every one of their followers to whichever
        master fired — mirroring one group's fills into another group's
        accounts.

        Falls back to owner-scoping when no master_id is given, which keeps
        every caller that predates groups working: with one master per owner the
        two answers are identical.
        """
        rows = accounts or []
        if owner_id:
            rows = [a for a in rows if a.get("owner_id") == owner_id]
        if master_id:
            master = next((a for a in rows if str(a.get("id")) == str(master_id)), None)
            followers = [a for a in rows
                         if not a.get("is_master") and a.get("status") == "active"
                         and str(a.get("master_id") or "") == str(master_id)]
            balance = 0.0
            if master:
                balance = float(master.get("allocated_balance") or master.get("balance")
                                or master.get("available_margin") or 0.0)
            return master, followers, balance
        master = next((a for a in rows if a.get("is_master")), None)
        followers = [a for a in rows
                     if not a.get("is_master") and a.get("status") == "active"]
        balance = 0.0
        if master:
            balance = float(master.get("allocated_balance") or master.get("balance")
                            or master.get("available_margin") or 0.0)
        return master, followers, balance

    def _master_balance_or_last(self, balance, master_row) -> float:
        """The master balance to size with: the fresh one, or the last good one.

        auto_ratio divides by this, and risk_engine REFUSES to size when it is 0
        rather than fall back to 1:1 — right, because that fallback once produced a
        610-lot target on a 70 USD account (2026-08-02). But refusing drops the
        event ENTIRELY and tells nobody: on 2026-09-04 it fired 9 times in a day
        while the master's Supabase row read a healthy 7000+ the whole time, so
        nine events were sized on nothing and nothing alerted.
        (Prathav, 2026-09-04: we should have a failure mechanism.)

        Substituting the last good value is safe in a way a 1:1 fallback is not —
        it is a REAL master balance, just not this instant's. And the ratio is
        deliberately built on TOTAL balance precisely because that barely moves
        (2026-08-03: available_margin swung 30% on unchanged positions), so a
        seconds-old figure is a faithful stand-in.
        """
        _mk = self._mid(master_row)
        # Normalise once, so the WRITE below is as safe as the read further
        # down. This attribute was a bare float before 2026-11-20; an engine
        # object carrying the old shape would otherwise raise on assignment,
        # on the order path, which is the one place that must never raise.
        if not isinstance(getattr(self, "_last_master_balance", None), dict):
            self._last_master_balance = {}
        try:
            b = float(balance or 0.0)
        except (TypeError, ValueError):
            b = 0.0
        if b > 0:
            self._last_master_balance[_mk] = b
            return b
        # Best-effort alert: this method is SYNCHRONOUS and is called from async
        # callers, so a loop is normally running — but a missing loop must never be
        # the thing that breaks sizing. The log line is the guaranteed record.
        def _alert(reason, key):
            try:
                asyncio.create_task(tg.notify_fail(
                    (master_row or {}).get("name") or "master", "-", "sizing", 0,
                    reason, key=key, window=tg.ONCE_WINDOW,
                ))
            except RuntimeError:
                pass

        # THIS master's last good figure. Reading another's would size a
        # follower against a balance from a different desk entirely: JD algo4
        # sat at 8509 and Dhwani at 5243 on 2026-11-19, so a crossed fallback
        # would have been ~38% out, silently, on every leg of that event.
        last = float(self._last_master_balance.get(_mk) or 0.0)
        if last > 0:
            logger.warning(
                "master balance read as 0 — sizing on the last known good value "
                "%.2f instead of dropping the event", last)
            _alert(f"master balance read 0; used last known {last:.2f}", f"mbal:stale:{_mk}")
            return last
        logger.error(
            "master balance read as 0 and there is no cached value — sizing will "
            "be refused for this event"
        )
        _alert("master balance read 0 and no cached value — events cannot be sized",
               f"mbal:none:{_mk}")
        return 0.0

    async def _claim_escalation(self, order_id) -> bool:
        """Claim the right to escalate ONE follower order. True if we won it.

        Two escalation tasks can target the same order — see the block in
        _escalate_unfilled_limit that calls this. The claim is atomic (SET NX) so
        exactly one wins, and it is taken only once every "should we act?" check
        has passed: a task that returns early never claims, so a later legitimate
        escalation of the same order is not blocked by it.

        TTL well past the escalation's own lifetime, so a task killed mid-flight
        cannot hold the claim for long.

        Answers True when Redis is unreachable. Refusing would disable escalation
        entirely during a Redis outage and strand the follower's limit, while the
        cancel-is-the-claim rule below still prevents the double-market on its
        own — this claim exists to make the exclusivity explicit and to save the
        loser a wasted cancel attempt, not as the only line of defence.
        """
        if not order_id or not self.redis:
            return True
        try:
            return bool(await self.redis.set(
                f"escalating:{order_id}", "1", nx=True, ex=ESCALATION_CLAIM_TTL))
        except Exception as e:
            logger.warning(f"Could not claim escalation for {order_id}: {e}")
            return True

    async def _safe_cancel(self, client, order_id, product_id) -> bool:
        """Cancel; return True only if it actually cancelled (order was open)."""
        try:
            await client.cancel_order(str(order_id), product_id=product_id)
            return True
        except Exception as e:
            logger.warning(f"Escalation cancel failed for {order_id}: {e}")
            return False

    async def _escalate_unfilled_limit(self, follower, client, order_id, product_id,
                                       symbol, side, qty, reduce_only, master_row,
                                       limit_price=None, master_order_id=None) -> None:
        """The follower's mirrored order rests as a GTC limit at the master's
        price. If it hasn't filled within ESCALATE_WAIT_SEC, MARKET it so the
        follower still gets in/out (team rule: "GTC daalo, 5s me fill na ho to
        market"). Only forces when still warranted, and never double-fills."""
        try:
            # Give the GTC limit the full window to fill at the master's price.
            await asyncio.sleep(ESCALATE_WAIT_SEC)
            if self._order_done(await self._safe_get_order(client, order_id)):
                return

            # THE MASTER'S OWN ORDER MUST HAVE FILLED FIRST. The 5s window is
            # measured from the master getting filled, not from us placing — the
            # master may rest a limit for hours, and forcing the follower in or out
            # while the master is still waiting is not copying, it is front-running
            # our own master.
            #
            # Skipping this check caused a place/cancel loop on live accounts
            # (2026-07-31, P-BTC-62800): the 30s order reconcile re-mirrored the
            # master's resting reduce-only limit, this escalation decided 5s later
            # that no close was needed and CANCELLED it, the reconciler re-placed
            # it 30s later, forever. Leaving the order resting breaks that loop —
            # the reconciler's idempotency check then sees it still live and does
            # nothing. When the master's order does fill, the fill event triggers
            # _escalate_after_master_fill instead.
            if master_order_id and master_row:
                mo = await self._safe_get_order(
                    self._get_master_client(master_row), master_order_id
                )
                if mo and not self._order_done(mo):
                    logger.debug(
                        "Escalation: master order %s on %s still resting — leaving "
                        "%s's mirror to wait with it", master_order_id, symbol,
                        follower.get("name"),
                    )
                    return

            # ---- Point 3 exceptions: leave the GTC limit RESTING (no market, no
            # cancel) and let it wait, when: ----
            # (a) REMOVED 2026-09-01 (desk call, Prathav): cheap tail ENTRIES
            #     (limit < 2) used to be left resting rather than marketed, on the
            #     grounds that a market order gives an awful fill on a sub-$2
            #     premium and not getting in is a free option. Exits were always
            #     exempt from it. Observed cost 2026-09-01 on P-BTC-75600-010926:
            #     the master took 10 lots at 1.6 as maker, our 12-lot mirror sat
            #     behind it in the queue, this guard declined to market at 5s, and
            #     the follower sat the trade out entirely. Cheap entries are now
            #     escalated like any other. If the slippage proves too expensive,
            #     bring it back as a PERCENTAGE (don't chase if the market is >X%
            #     worse than our limit) rather than a flat premium cutoff, which
            #     treated a 1.9 option and a 0.1 option identically.

            # Is forcing still warranted?
            if reduce_only:
                # Only force-close if the follower is STILL over its rebalance
                # target (guards against the master cancelling/re-quoting the close).
                cq, cur = await self._follower_close_qty(client, follower, symbol, master_row)
                if cq is None:
                    # Sizing unavailable (ratio unreadable). Leave the limit resting
                    # rather than marketing an amount we cannot justify — see the
                    # cap below for what happened when this fell through.
                    logger.warning(
                        f"Escalation: close sizing unavailable for {follower['name']} "
                        f"{symbol} — leaving the limit resting, not forcing anything"
                    )
                    return
                if cq < 1:
                    logger.info(f"Escalation: no close needed for {follower['name']} {symbol}; cancelling stale limit.")
                    await self._safe_cancel(client, order_id, product_id)
                    return
            else:
                # (b) master's own order isn't filled yet (master has no position):
                #     don't force the follower in AHEAD of the master — leave the
                #     limit resting and wait (the 15s reconcile matches it later).
                msz = await self._master_position_size(master_row, symbol)
                if msz is not None and msz == 0:
                    logger.info(f"Escalation: master not in {symbol} yet — leaving {follower['name']} limit resting to wait.")
                    return

            # TWO escalations can legitimately target the SAME follower order.
            # One is spawned when the mirror is placed; another when the master's
            # own limit fills (_escalate_after_master_fill), because the first one
            # returns without acting while the master is still resting. Both then
            # sleep ESCALATE_WAIT_SEC and wake up wanting to cancel-and-market the
            # same lots.
            #
            # Observed live 2026-08-28, C-BTC-82000-280826:
            #   04:01:25.307  Escalated unfilled limit -> MARKET qty 20 (1501921046)
            #   04:01:25.307  WARN  Escalation cancel failed for 1501920742: 400
            #   04:01:28.100  ERROR Escalation market order failed [sell qty=20]: 400
            # Two tasks, one order. The follower ended correct at 20 only because
            # Delta rejected the second market order. Nothing in the code stopped
            # it: the old guard asked `if not cancelled and _order_done(od)`, and a
            # CANCELLED-but-unfilled order is not "done" (state 'cancelled',
            # unfilled_size still 20), so the loser of the race fell straight
            # through and marketed the full 20 a second time. Had Delta accepted
            # it, the follower would have been short 40 against a target of 20.
            #
            # The same guard had a second hole: if the cancel merely FAILED while
            # the limit was still resting, we marketed on top of a live order.
            #
            # Both close the same way — CANCELLING IS THE CLAIM. Only one caller
            # can successfully cancel a live order, so a successful cancel is the
            # licence to market, and nothing else is. The Redis claim above it
            # makes that exclusivity explicit rather than leaning on Delta's error
            # semantics; neither is load-bearing alone.
            if not await self._claim_escalation(order_id):
                logger.info(
                    f"Escalation skipped for {follower['name']} {symbol}: another "
                    f"escalation already owns mirror {order_id}"
                )
                return

            cancelled = await self._safe_cancel(client, order_id, product_id)
            od = await self._safe_get_order(client, order_id)
            if not cancelled:
                state = (od.get("state") or "").lower() if od else ""
                why = (
                    "unreadable" if not od
                    else "already filled" if self._order_done(od)
                    else "still resting" if state in ("open", "pending")
                    else f"already {state or 'gone'}"
                )
                logger.info(
                    f"Escalation aborted for {follower['name']} {symbol}: could not cancel "
                    f"mirror {order_id} ({why}) — not marketing on top of an order we do "
                    f"not own. The 15s reconciler covers the position if one is owed."
                )
                return

            # Market only the UNFILLED remainder, never more than intended.
            market_qty = int(qty) - self._filled_size(od)
            if reduce_only:
                cq, _cur = await self._follower_close_qty(client, follower, symbol, master_row)
                # `cq is None` means the ratio could not be computed. Treating that
                # as "no cap" markets the follower's ENTIRE order: on 2026-08-04
                # P-BTC-63000-040826 this sold 7 then 9 lots when the target was 2,
                # flattening the follower — which the reconciler then bought back,
                # leaving the position briefly unprotected too. Refuse instead; the
                # reconciler squares the position up once the ratio reads again.
                if cq is None:
                    logger.warning(
                        f"Escalation: close sizing unavailable for {follower['name']} "
                        f"{symbol} — refusing to market {market_qty} on an unknown ratio"
                    )
                    return
                market_qty = min(market_qty, cq)
            if market_qty < 1:
                return
            # The GTC limit didn't fill at the master's price within the window —
            # MARKET the remainder so the follower gets filled (team rule: GTC,
            # then market after 5s). NOT fok (Delta rejects it); a bare market
            # order fills against the book immediately.
            try:
                resp = await client.place_order(
                    symbol=symbol, side=(side or "").lower(), size=int(market_qty),
                    order_type="market_order", reduce_only=reduce_only,
                )
                oid = resp.get("id") or resp.get("result", {}).get("id")
                logger.info(f"Escalated unfilled limit -> MARKET for {follower['name']} {symbol} qty {market_qty} (order {oid})")
                # Re-point the map and the ledger at the order that will ACTUALLY
                # fill. Without this both still name the limit we just cancelled, so
                # anything later asking "what did the follower do for this master
                # order?" reads a cancelled-unfilled order and concludes nothing —
                # 2026-09-01 20:24 on P-BTC-75200-020926 the master's completion
                # event hit exactly that and logged "mirror ... is gone without
                # filling - nothing to edit, leaving it to the reconciler".
                if oid and master_order_id:
                    try:
                        await self.redis.hset(
                            f"ordermap:{master_order_id}", follower["id"], str(oid))
                        await self.redis.expire(
                            f"ordermap:{master_order_id}", 7 * 24 * 3600)
                        await ledger.record_follower_leg(
                            self.redis, master_order_id, follower["id"],
                            status="placed", follower_order_id=oid,
                            reason=f"escalated to market ({int(market_qty)} lots)",
                        )
                    except Exception as e:
                        logger.warning(
                            f"Escalation: could not re-point map/ledger for "
                            f"{follower.get('name')} {symbol} -> {oid}: {e}"
                        )
                # Escalating a resting limit to market is the engine doing its
                # job, not a fault; not notified, same reason as a plain fill.
            except Exception as e:
                resp_obj = getattr(e, "response", None)
                body = ""
                if resp_obj is not None:
                    try:
                        body = resp_obj.text
                    except Exception:
                        body = ""
                logger.error(
                    f"Escalation market order failed for {follower['name']} "
                    f"[{symbol} {(side or '').lower()} qty={int(market_qty)} reduce_only={reduce_only} type=market]: "
                    f"{e} | body={body}"
                )
                key = f"fail:{follower.get('id')}:{symbol}:{side}:escalate"
                asyncio.create_task(tg.notify_fail(
                    follower.get("name"), symbol, side, int(market_qty), _short_reason(e, body), key=key,
                ))
        except Exception as e:
            logger.error(f"Escalation error for {symbol}: {e}")

    async def _master_resized(self, master_order_id, follower_id, master_qty) -> bool:
        """Did the master change this order's SIZE since this follower's mirror
        was placed or last edited? (`ordersize` records it.) Unknown → yes, so
        a resize is never missed."""
        try:
            was = await self.redis.hget(f"ordersize:{master_order_id}", follower_id)
            return was is None or abs(float(was) - float(master_qty)) > 1e-9
        except Exception:
            return True

    @staticmethod
    def _mirror_cid(master_order_id) -> str:
        """client_order_id for a mirror: names the master order it copies, so a
        cancel can find exactly this copy. Unique per placement (Delta requires
        uniqueness across open orders, and a later re-place of the same master
        order must not collide with an old one); max 32 chars. Letters, digits
        and an underscore only — the characters Delta's own documented example
        uses ("my_signal_345212"); others are not documented."""
        import uuid
        return f"mo{master_order_id}_{uuid.uuid4().hex[:6]}"[:32]

    async def _find_follower_order(self, client, event: dict):
        """Locate the follower's copy of a master order, for self-healing a
        cancel when the id map is missing/stale.

        A copy placed since 2026-11-24 carries its master order id in its
        client_order_id, and that is matched EXACTLY. Otherwise: stops by
        product + leg; a plain order only by side AND an exact price, and never
        one that is tagged as the copy of a DIFFERENT master order. With no
        price to match on, nothing — the old "any same-side order" match
        cancelled the copy of another order: 2026-11-24 12:00:44 IST,
        C-BTC-62800, JD algo4's 0.2s order was cancelled with no price and
        JD algo3's copy of order 1710310326 was cancelled in its place."""
        product_id = event.get("product_id")
        stop_order_type = event.get("stop_order_type")
        side = (event.get("side") or "").lower()
        limit_price = event.get("limit_price")
        tag = f"mo{event.get('master_order_id')}_" if event.get("master_order_id") else None
        orders = []
        for st in ("pending", "open"):
            try:
                orders += await client.get_open_orders(state=st)
            except Exception:
                pass
        if tag:
            for o in orders:
                if str(o.get("client_order_id") or "").startswith(tag):
                    return str(o.get("id"))
        for o in orders:
            if str(o.get("product_id")) != str(product_id):
                continue
            if stop_order_type:
                if o.get("stop_order_type") == stop_order_type:
                    return str(o.get("id"))
                continue
            if str(o.get("client_order_id") or "").startswith("mo"):
                continue          # the tagged copy of some OTHER master order
            if (o.get("side") or "").lower() != side or o.get("stop_order_type"):
                continue
            if limit_price is not None and str(o.get("limit_price")) == str(limit_price):
                return str(o.get("id"))
        return None

    async def _settle_exit_after_cancel(self, follower: dict, client, symbol: str,
                                        master_row: dict, ref_price: float = 0.0) -> None:
        """The master cancelled a plain resting order on `symbol`. If that leaves the
        follower holding MORE than its share of what the master still holds, close the
        difference at market now.

        This is the 67200 fix. The master rested a full-size exit limit at 1.2; it
        half-filled, so the master ended at -1464. The follower's mirrored exit limit
        never filled at all, and when the master cancelled the remainder we faithfully
        cancelled the follower's copy too — taking the follower out of the queue while
        it was still holding everything. Mirroring the cancel is literally correct and
        semantically backwards: the master cancels because it GOT what it wanted, so
        copying that to a follower which achieved nothing locks in the divergence.

        A cancel is the ideal moment to settle: unlike a timer, it's the master itself
        telling us the episode is over, so there's nothing left to wait for. Market
        (not limit) is right here — the master just abandoned that price.

        Only ever REDUCES, and only when the follower is genuinely above target, so a
        cancel on an unrelated/unfilled entry order is a no-op. The 15s reconciler
        remains the backstop for a master that never cancels at all."""
        name = follower.get("name") or "Follower"
        try:
            # Hands-off: the master's SL/TP triggered on this symbol. Its leftover
            # resting orders then get cancelled, which used to land here and force a
            # close — observed live 2026-08-03 closing 29 lots of P-BTC-62000-030826
            # right after the master's TP fired, instead of letting the follower's
            # own stop do it.
            hoff = await ledger.is_hands_off(self.redis, follower.get("owner_id"),
                                             follower.get("id"), symbol)
            if hoff:
                logger.info(
                    f"Exit settle skipped for {name} on {symbol} — hands-off "
                    f"({hoff.get('reason')}); its own stop closes this leg"
                )
                return
            signed = float(await self._position_size_signed(client, symbol))
            if signed == 0:
                return  # follower already flat — nothing owed
            master_now = await self._master_position_size(master_row, symbol, fresh=True)
            if master_now is None:
                return  # can't read the master — leave it to the reconciler
            # Target with round_up=True deliberately: the SAME rounding the open used
            # to size this position, and the same the reconciler's trim uses. Using
            # the floor-based _follower_close_qty here would close one lot more than
            # the reconciler considers correct, and the two would disagree forever.
            #
            # min_one=False because this asks what the follower should still HOLD,
            # not what to place. min_one exists so a fractional share on an ORDER
            # (0.4 lots) punches 1 instead of being dropped to nothing — applied to
            # a target it means "never reach 0", so a fully-exited master can never
            # take the follower flat. Observed 2026-09-01 on P-BTC-77000-010926:
            # master closed its whole -2470, target came back 1 instead of 0, this
            # path closed 27 of the follower's 28 and the last lot sat until the
            # reconciler's stale-orphan sweep took it 6m31s later. Matches the five
            # sibling target calls (incl. the filled_exit path that closed P-BTC-
            # 77200 correctly in the same second) and the guard below, whose
            # `master_now and` already expects a legitimate 0 here.
            target = self.risk_engine.calculate_follower_quantity(
                abs(float(master_now)), ref_price or 0.0, follower,
                round_up=True, min_one=False,
            )
            if master_now and int(target) < 1:
                logger.warning(
                    f"Exit settle for {name} on {symbol}: sizing unavailable "
                    f"(master {master_now}) — not closing on an unknown ratio"
                )
                return
            held = int(abs(signed))
            close_qty = held - int(target)
            side = "buy" if signed < 0 else "sell"
            # OTHER EXITS ALREADY RESTING on this leg will reduce the follower
            # too. Marketing the whole gap on top of them over-closes when they
            # fill: the master's exit A fills (target 23), he cancels exit B, this
            # sells 34 - 23 = 11 at market — and A's own mirror, still in its 5s
            # window, then fills 11 more, leaving 12. So the settle only sells
            # what nothing resting will. Under-closing is the safe side: the
            # reconciler trims what is left ten seconds later.
            covered = await self._resting_same_side(client, symbol, side)
            if covered is None:
                # Same rule as _follower_resting_cover: an unreadable book means
                # behave as before, not refuse to close on an unknown.
                logger.warning(f"Exit settle for {name} on {symbol}: could not read resting orders — settling the full gap")
                covered = 0
            if covered:
                logger.info(
                    f"Exit settle for {name} on {symbol}: {covered} already resting to "
                    f"close — settling {max(0, close_qty - covered)} of the {close_qty} gap"
                )
                close_qty -= covered
            # Same deadband as the reconciler, so the two can't disagree about what
            # counts as out of sync and undo each other.
            if close_qty < _size_deadband(target):
                return  # already at (or near) target — nothing owed
            await client.place_order(
                symbol=symbol, side=side, size=int(close_qty),
                order_type="market_order", reduce_only=True,
            )
            logger.info(
                f"Exit settle after master cancel: closed {int(close_qty)} on {symbol} for "
                f"{name} ({held} -> {int(target)}, master now {master_now:+.0f}) — the master "
                f"abandoned its exit price but the follower had not exited"
            )
            # Routine exit settle — the engine working; not notified.
        except Exception as e:
            body = getattr(getattr(e, "response", None), "text", "")
            logger.warning(f"Exit settle after cancel failed for {name} {symbol}: {e} {body}")
            asyncio.create_task(tg.notify_fail(
                name, symbol, "close", None, _short_reason(e, body),
                key=f"settle:{follower.get('id')}:{symbol}", window=tg.ONCE_WINDOW,
            ))

    async def _mirror_cancel(self, master_order_id: str, event: dict | None = None) -> None:
        # TOMBSTONE THE MASTER ORDER FIRST.
        #
        # The 30s order reconcile re-mirrors the master's resting limits from a
        # snapshot it took moments earlier. If the master cancels between that
        # snapshot and the event being handled, the reconcile resurrects a dead
        # order — and the follower is left holding one nothing will ever cancel,
        # because the master's order is gone and no further cancel event will
        # ever name it.
        #
        # 2026-11-19 14:57:51 on C-BTC-69000-201126, Pratik's desk:
        #   :51.121  master cancelled 1696147383
        #   :51.242  "Reconcile: re-mirrored 1 resting limit order(s)"
        #   :51.656  Cancelled mirrored order 1696147507   (the cancel worked)
        #   :54.036  Mirrored 1696147383 -> Dhwani1 1696325930 (2996)  (resurrected)
        # It sat in his book until he cancelled it by hand ~3.5 hours later.
        #
        # Written before anything else here, because the cancel is handled
        # before the stale place — so by the time _mirror_place looks, the
        # tombstone is already there.
        try:
            await self.redis.setex(f"ocancel:{master_order_id}", 600, "1")
        except Exception as e:
            logger.warning(
                f"Could not tombstone cancelled master order {master_order_id} "
                f"({e}) — a stale re-mirror could resurrect it"
            )
        key = f"ordermap:{master_order_id}"
        try:
            mapping = await self.redis.hgetall(key)
        except Exception as e:
            logger.error(f"Failed to read order map {key}: {e}")
            mapping = {}

        product_id = (event or {}).get("product_id")
        symbol = (event or {}).get("symbol")

        # A protective order = stop / SL / TP / bracket leg. Decide ONCE, from the
        # MASTER's position, whether this cancel is genuine or an SL/TP-hit:
        #   • master still HOLDS the position  -> the user cancelled/edited the stop
        #       intentionally  -> propagate the cancel to followers.
        #   • master is FLAT                    -> the leg vanished because the SL/TP
        #       HIT (OCO) -> keep each follower's own (jittered) bracket so it closes
        #       its own position; don't strip its protection.
        is_protective = bool(
            (event or {}).get("stop_order_type")
            or (event or {}).get("stop_price")
            or (event or {}).get("is_bracket")
        )
        # Master row is needed both for the protective check below and for the
        # post-cancel exit settle further down, so resolve it once.
        # ONE read serves the master here, the self-heal follower list further
        # down, and the per-follower lookup inside the loop after it — three
        # separate queries before, the last of them once per follower.
        #
        # Read unscoped and filtered here because those three scoped differently:
        # the master was owner-scoped, the self-heal list had NO owner filter, and
        # the per-follower lookup was by id alone. Reading everything reproduces
        # each of them exactly; narrowing the read would quietly change the
        # self-heal set.
        _accounts = await self._read_accounts() or []
        _by_id = {a.get("id"): a for a in _accounts if a.get("id")}
        master_row = None
        # WHICH master cancelled: the event names it. Picking "the owner's
        # master" took the FIRST master an owner has, so with two groups a
        # cancel could be sized against the other group's master.
        if symbol and event:
            master_row = self._event_master(_accounts, event)
        if is_protective and symbol and event:
            # Did the master CANCEL this stop, or did it FIRE?
            #
            # Delta tells us directly: reason="stop_cancel" for a deliberate cancel,
            # "stop_trigger"/fill when it fires. That distinction is critical here
            # because follower stops are JITTERED to a slightly different price —
            # the master's stop firing says nothing about whether the follower's
            # has fired, so:
            #   • deliberate cancel -> the follower's copy is now orphaned, cancel it
            #   • anything else     -> LEAVE the follower's stop alone and let its
            #     own trigger do the work (stripping it would leave the position
            #     unprotected, the same failure as C-BTC-67500 having no SL).
            #
            # Previously this was inferred from the master's POSITION alone, which
            # misreads a TP firing on a PARTIAL close: the master is still holding,
            # so it looked like a manual cancel and the follower's protection was
            # stripped while its own (jittered) stop had not yet triggered.
            _reason = (event.get("reason") or "")
            if _reason != "stop_cancel":
                logger.info(
                    f"Protective order on {symbol} vanished (reason "
                    f"{_reason or 'unknown'}) — not a deliberate cancel, "
                    f"leaving follower stops in place to trigger on their own."
                )
                # Hands-off requires POSITIVE evidence that the stop FIRED, not
                # merely "this wasn't a deliberate cancel". An unknown reason must
                # NOT freeze the leg: hands-off blocks reconciliation for up to a
                # day, and that would stop the follower being closed when the master
                # exits gradually via partial exits and ends up flat — a case that
                # must still be followed. Keeping the follower's stop is safe on an
                # unknown reason; disabling the safety net on one is not.
                if _reason == "stop_trigger":
                    await self._mark_hands_off(
                        event, master_order_id, "master SL/TP triggered",
                    )
                return
            master_sz = await self._master_position_size(master_row, symbol, fresh=True)
            if master_sz is not None and master_sz == 0:
                # Master EXITED this symbol. By strategy decision we do NOT
                # force-close followers when the master's own SL/TP HIT: each
                # follower has its own mirrored (jittered) SL/TP that closes at
                # ~the same level, and forcing a market close caused wasteful
                # sell-then-buyback round-trips with bad fills in fast moves.
                #
                # But "the master is flat and a protective order vanished" does NOT
                # by itself mean the SL/TP fired. The exchange cancels the leftover
                # bracket (reason=stop_cancel) whenever a position closes, however
                # it closed — including a manual limit/market close. Treating that
                # cleanup as a trigger left the follower waiting on a stop that was
                # never going to fire: 2026-09-01 01:27:40 on P-BTC-78200-010926 the
                # master closed 1000 lots with a plain limit at 205, the exchange
                # tidied away his stop, this branch read it as "his SL/TP hit", and
                # 12 follower lots sat in an abandoned position for 6m30s.
                #
                # So ASK, don't assume. The block above already holds itself to this
                # standard (it demands reason == "stop_trigger" as positive evidence
                # before marking hands-off); this one now does too.
                #   manual  -> the follower's stop is far from price and will never
                #              fire. It is an orphan. Close it now.
                #   sl_tp   -> strategy: leave it, its own jittered stop does the job.
                #   unknown -> never force-close on a guess. Leave it; the reconciler
                #              retries and falls back to STALE_ORPHAN_SEC.
                exit_kind = await self._classify_master_exit(master_row, symbol)
                if exit_kind != "manual":
                    logger.info(
                        f"Master exited {symbol} (exit reads '{exit_kind}') — leaving "
                        f"followers to their own jittered SL/TP (no forced close)."
                    )
                    return
                logger.info(
                    f"Master exited {symbol} MANUALLY — followers' jittered stops sit "
                    f"away from price and will not fire; closing their legs now."
                )
                try:
                    # Scope to THIS MASTER's followers (see _split_accounts).
                    fq = (self.db.table("accounts").select("*")
                          .eq("is_master", False).eq("status", "active"))
                    if (event or {}).get("master_account_id"):
                        fq = fq.eq("master_id", event["master_account_id"])
                    elif (event or {}).get("owner_id"):
                        fq = fq.eq("owner_id", event["owner_id"])
                    _followers = fq.execute().data or []
                except Exception as e:
                    logger.warning(
                        f"manual-exit close: could not load followers for {symbol}: {e} "
                        f"— leaving it to the reconciler"
                    )
                    return
                for _f in _followers:
                    # HANDS-OFF WINS. If this leg is marked hands-off, the engine
                    # has already SEEN the master's stop fire — `master_stop_filled`
                    # with reason == "stop_trigger", positive evidence off the
                    # websocket — and decided the follower's own stop closes it.
                    # Force-closing here contradicts a decision taken seconds
                    # earlier with better information.
                    #
                    # It did exactly that on 2026-12-01 02:15 on C-BTC-61400-011226:
                    #
                    #   02:15:40  hands-off marked for 2 followers — master SL/TP
                    #             triggered; their own stops will close these legs
                    #   02:15:45  Master exited MANUALLY — closing their legs now
                    #
                    # Dhwani1's own stop had already filled at 38; the redundant
                    # close then failed with "no liquidity" and raised two false
                    # alarms. Dhwani2 was market-closed at 86% slippage on a book
                    # that was empty — the cost of the contradiction.
                    #
                    # WHY THE CLASSIFIER CANNOT SEE THIS. _classify_master_exit
                    # reads the most recent filled order for a stop_order_type,
                    # but when a stop triggers Delta CANCELS the stop order and
                    # fills through a new plain one:
                    #
                    #   1730799612  buy 3000  filled 3000  stop_order_type=None
                    #   1730659403  buy 3000  filled 0     stop_loss_order, cancelled
                    #
                    # So a triggered stop is indistinguishable from a manual close
                    # in that history, and it answered "manual" 24 times out of 24
                    # in the retained logs — the "sl_tp" branch had never once run.
                    if await ledger.is_hands_off(
                            self.redis, _f.get("owner_id"), _f.get("id"), symbol):
                        logger.info(
                            f"Master exited {symbol}: leaving {_f.get('name')} to its "
                            f"own stop — this leg is hands-off (its master's SL/TP "
                            f"fired), so the 'manual exit' reading is wrong here"
                        )
                        continue
                    _c = await self._get_follower_client(_f)
                    if _c is None:
                        continue
                    # No-op if that follower is already flat (its own bracket may
                    # have closed it), so this cannot double-close.
                    await self._close_follower_position(_c, symbol, _f.get("name", ""))
                return
            # else: master still holds it (or size unknown) -> genuine cancel, propagate.

        # Determine the set of followers to act on: mapped ones, plus (for
        # self-heal) all active followers if we have no mapping.
        targets = dict(mapping) if mapping else {}
        if not targets and event:
            # THIS MASTER'S followers only. This used to be every active
            # follower in the system ("deliberately NOT owner-scoped"), and the
            # exit settle below then sized each one against THIS master's
            # position. 2026-11-24 12:00:42 IST, C-BTC-62800: JD algo4 placed a
            # limit and cancelled it ~0.2s later, before any copy existed, so
            # there was no mapping — and Dhwani1, in another group entirely, was
            # "settled" to its share of JD algo4's +500: 2602 lots closed,
            # 3011 -> 409, and not recovered because Dhwani's entry was stale.
            targets = {a["id"]: None for a in _accounts
                       if not a.get("is_master") and a.get("status") == "active"
                       and self._follows(a, master_row)}

        # auto_ratio divides by the master's balance, and these follower rows come
        # straight from the DB without it — so the settle below saw an unreadable
        # ratio every time and silently refused to act. Same omission as
        # _escalate_after_master_fill.
        cancel_master_balance = 0.0
        if master_row:
            cancel_master_balance = float(
                master_row.get("allocated_balance") or master_row.get("balance")
                or master_row.get("available_margin") or 0.0
            )

        for follower_id, follower_order_id in targets.items():
            follower_row = _by_id.get(follower_id)
            if not follower_row:
                continue
            # Belt and braces: never act on a follower of a DIFFERENT master,
            # whatever list it arrived in. Its position must only ever be sized
            # against its own master.
            if master_row and not self._follows(follower_row, master_row):
                logger.info(
                    f"Cancel of {master_order_id} on {symbol}: skipping "
                    f"{follower_row.get('name')} — it follows a different master"
                )
                continue
            follower_row = dict(follower_row)  # per-follower, not shared state
            follower_row["master_balance"] = cancel_master_balance
            client = await self._get_follower_client(follower_row)
            if not client:
                continue

            try:
                if follower_order_id:
                    await client.cancel_order(str(follower_order_id), product_id=product_id)
                    logger.info(f"Cancelled mirrored order {follower_order_id} for follower {follower_id}")
                else:
                    raise RuntimeError("no mapped id")
            except Exception as e:
                # Self-heal: find the matching order on the exchange and cancel it.
                if event:
                    try:
                        foid = await self._find_follower_order(client, event)
                        if foid:
                            await client.cancel_order(foid, product_id=product_id)
                            logger.info(f"Self-healed cancel: cancelled {foid} for follower {follower_id}")
                        else:
                            # NAME THE LEG, and pick the level by what it means.
                            #
                            # This used to print the follower's UUID and nothing
                            # else, at WARNING. On 2026-11-23 12:00:02-05 the
                            # master closed his whole book and nine of these
                            # landed in four seconds, every one identical and
                            # none of them attributable to a symbol.
                            #
                            # Two different situations reach here:
                            #   * no mapping ever existed and nothing on the
                            #     exchange matches -> the follower never had a
                            #     mirror for this order. After a master closes
                            #     out, that is the expected state, not a fault.
                            #   * a mapping DID exist, its cancel failed, and
                            #     the search found nothing -> the order we
                            #     believed in is unaccounted for. Worth a look.
                            _msg = (f"Cancel for master order {master_order_id} "
                                    f"({symbol or 'unknown symbol'}): no matching order on "
                                    f"{follower_row.get('name') or follower_id}")
                            if follower_order_id:
                                # DELTA'S REASON, not just the status line. Every
                                # other failure path in this engine captures
                                # e.response.text and this one did not, so on
                                # 2026-11-25 at 12:00 five of these could be read
                                # down to the leg and still not explained — "400
                                # Bad Request" and nothing more. Whether the order
                                # was already gone or the cancel genuinely failed
                                # are opposite answers and the body is what tells
                                # them apart.
                                _body = getattr(getattr(e, "response", None), "text", "") or ""
                                logger.warning(
                                    f"{_msg} — its mapped mirror {follower_order_id} could not "
                                    f"be cancelled either: {_short_reason(e, _body)}"
                                    f"{' | ' + _body[:300] if _body else ''}")
                            else:
                                logger.info(f"{_msg} — it never had one, nothing to cancel")
                    except Exception as e2:
                        logger.warning(f"Failed self-heal cancel for {follower_id}: {e2}")
                else:
                    logger.warning(f"Failed to cancel mirrored order {follower_order_id}: {e}")

            # The follower's mirrored order is now gone. If this was an EXIT the
            # follower never actually completed, finish it — see the method docstring.
            # Runs AFTER the cancel so there's no resting reduce-only left to fill
            # on top of the market close (which would over-close the follower).
            if not is_protective and symbol and master_row:
                await self._settle_exit_after_cancel(
                    follower_row, client, symbol, master_row,
                    ref_price=float((event or {}).get("limit_price") or 0.0),
                )
        # CANCELLED AFTER A PARTIAL FILL. Escalation no longer forces our mirror to
        # market on a partial (see process_order_event) — our limit queues alongside
        # the master's and waits. So when he abandons the rest, whatever he DID fill
        # is final, and the follower belongs at its share of that. _settle_exit_after
        # _cancel above only handles holding too MUCH; nothing topped up a partial
        # entry, which would leave the follower permanently short of a trade the
        # master really made. (Prathav, 2026-09-04: wait for the full fill, or settle
        # if he cancels after a partial.)
        #
        # Pass the mapping explicitly: the ordermap key is deleted below, and this
        # runs as a task that outlives that.
        if not is_protective and symbol and master_row and mapping:
            _sz = float((event or {}).get("size") or 0)
            _unf = (event or {}).get("unfilled_size")
            if _unf is not None and 0 < (_sz - float(_unf)) < _sz:
                logger.info(
                    f"master cancelled {master_order_id} on {symbol} after filling "
                    f"{_sz - float(_unf):.0f} of {_sz:.0f} — settling followers to "
                    f"their share of what actually filled"
                )
                asyncio.create_task(self._confirm_order_copied(
                    event, master_order_id, mapping=dict(mapping)))

        # The ordermap entry goes away below, but the ledger keeps the audit trail:
        # stamp the master order cancelled so a mirrored-then-cancelled order is
        # never read back as "the follower still has this".
        await ledger.mark_state(self.redis, master_order_id, "cancelled")
        for follower_id in targets:
            await ledger.record_follower_leg(
                self.redis, master_order_id, follower_id,
                status="cancelled", reason="master cancelled the order",
            )
        try:
            await self.redis.delete(key)
        except Exception:
            pass

    async def handle_sl_tp(self, account_id: str, symbol: str, sl_price: float = None, tp_price: float = None) -> None:
        logger.info(f"Copying SL/TP order for follower {account_id} on {symbol}: SL={sl_price}, TP={tp_price}")
        client = self.connection_manager.get_client(account_id)
        if not client:
            logger.error(f"DeltaClient not found for account {account_id}")
            return
            
        try:
            # For simplicity, edit bracket order on positions
            # We can find open orders/brackets if supported or just log.
            pass
        except Exception as e:
            logger.error(f"Failed to copy SL/TP to follower {account_id}: {e}")
