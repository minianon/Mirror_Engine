import asyncio
import json
import logging
import time
from typing import Optional
from app.services.delta_client import DeltaClient
from app.models.trade import TradeEvent, TradeSide, TradeType
from app.core.order_ledger import master_filled_key
from app.core.account_cache import account_cache
from app.database import db

logger = logging.getLogger(__name__)

# How often to reconcile the master's resting limit orders onto followers, as a
# safety net for any order the WS create event missed (or that was resting while
# the backend was down). Idempotent, so it only ever places what's missing.
RECONCILE_INTERVAL_SEC = 30
# How often to reconcile follower POSITIONS against the master's — recovers a
# leg the live copy missed (e.g. a WS-dropped entry) and closes any follower leg
# the master no longer holds. Faster than the order reconcile (per desk: 10s).
# 15s was paced for the 13-21s order latency of 2026-07-30, so there was room to
# tighten it. 5s was too far: measured over the 14h either side of the change,
# order-mirror latency went p90 0.03s -> 0.22s and max 1.34s -> 5.35s, and 5.35s
# is at Delta's ~5s signature window — the same event-loop pressure that had
# orders arriving 13-21s late and rejected as expired_signature in July. No
# rejection actually occurred, but the trend is the warning. 10s keeps a two-pass
# confirmation at ~20s (vs ~30s originally) for half the added load.
POSITION_RECONCILE_SEC = 10


class TradeListener:
    def __init__(self, redis_client=None) -> None:
        self.redis = redis_client
        self.client: Optional[DeltaClient] = None
        self.master_account: Optional[dict] = None
        self._running = False
        self._reconcile_task: Optional[asyncio.Task] = None
        self._pos_reconcile_task: Optional[asyncio.Task] = None

    async def start(self, master_account: dict) -> None:
        """
        Start the listener for the master account.
        Instantiates DeltaClient and connects to its WebSocket feed.
        """
        self.master_account = master_account
        self._running = True
        logger.info(f"Starting TradeListener for master account: {master_account['name']}")

        self.client = DeltaClient(
            api_key=master_account["api_key"],
            api_secret=master_account["api_secret"],
            environment=master_account.get("environment", "demo")
        )

        # Connect websocket with on_fill and on_position callbacks
        await self.client.connect_websocket(
            on_fill_callback=self.on_order_fill,
            on_position_callback=self.on_position_update
        )

        # Safety net: periodically re-mirror the master's resting limit orders.
        self._reconcile_task = asyncio.create_task(self._reconcile_loop())
        # Faster safety net: reconcile follower POSITIONS to the master every 10s.
        self._pos_reconcile_task = asyncio.create_task(self._position_reconcile_loop())

    async def stop(self) -> None:
        """
        Stop the listener and close connections.
        """
        self._running = False
        for attr in ("_reconcile_task", "_pos_reconcile_task"):
            t = getattr(self, attr, None)
            if t and not t.done():
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass
            setattr(self, attr, None)
        if self.client:
            logger.info("Stopping TradeListener and DeltaClient websocket connection...")
            await self.client.close()
            self.client = None
        self.master_account = None

    async def _reconcile_loop(self) -> None:
        """Every RECONCILE_INTERVAL_SEC, ensure each of the master's resting plain
        limit ENTRY orders is mirrored. The copy engine is idempotent per
        (master_order_id, follower), so this only fills gaps — it never dupes.
        Deliberately scoped to plain limits: bracket SL/TP are placed via the
        position-open path and aren't tracked by master_order_id, so reconciling
        them could double-place."""
        # small initial delay so the WS snapshot/auth settles first
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            return
        while self._running:
            try:
                await self._reconcile_orders()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Order reconcile pass failed: %s", e)
            try:
                await asyncio.sleep(RECONCILE_INTERVAL_SEC)
            except asyncio.CancelledError:
                break

    async def _position_reconcile_loop(self) -> None:
        """Every POSITION_RECONCILE_SEC, snapshot the master's open positions and
        hand them to the copy engine, which opens any leg a follower is missing
        and closes any leg the master no longer holds."""
        logger.info("Position reconcile loop started for master %s (every %ss)",
                    (self.master_account or {}).get("name"), POSITION_RECONCILE_SEC)
        try:
            await asyncio.sleep(8)  # let the WS + first order-reconcile settle
        except asyncio.CancelledError:
            return
        while self._running:
            try:
                await self._push_position_reconcile()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Position reconcile pass failed: %s", e)
            try:
                await asyncio.sleep(POSITION_RECONCILE_SEC)
            except asyncio.CancelledError:
                break

    async def _push_position_reconcile(self) -> None:
        if not self.client or not self.master_account:
            return
        try:
            positions = []
            # STRICT. A failed read used to come back as an empty list, which
            # reads as "the master is flat on everything" -- and every follower
            # leg then looks like a position its master has exited. Two of
            # those in a row (a Delta blip, a rate limit) and the sweep closes
            # the client's whole book. Raise instead; the handler below skips
            # the pass, and the next one is ten seconds away.
            for p in await self.client.get_positions(strict=True):
                sz = float(p.get("size") or 0)
                if sz == 0:
                    continue
                positions.append({
                    "symbol": p.get("product_symbol") or p.get("symbol"),
                    "size": sz,
                    "mark": p.get("mark_price"),
                    # Master's entry price — the reconciler compares it against the
                    # current mark to decide whether recovering a STALE leg is still
                    # worth doing, instead of refusing outright (see _price_drift_ok).
                    "entry": p.get("entry_price"),
                })
        except Exception as e:
            logger.warning("Position reconcile: could not fetch master positions: %s", e)
            return
        payload = {
            "action": "reconcile_positions",
            "owner_id": self._owner_id(),
            "master_account_id": self._master_id(),
            "positions": positions,
        }
        await self.redis.lpush("order_events", json.dumps(payload))

    def _owner_id(self):
        """The master's CURRENT owner — never the one captured at startup.

        self.master_account is a snapshot taken in start(), and every event used
        to stamp its owner_id straight from that dict. copy_engine scopes the
        follower lookup by the event's owner_id, so the instant an account
        changed hands the running listener went on stamping the PREVIOUS owner
        and the engine found nobody to copy to.

        That is not hypothetical. On 2026-11-11 both accounts were transferred
        from admin@vitti.capital to shahkajal991@gmail.com while the engine was
        running. For the next ~25 minutes every sizing call logged "master
        balance read as 0" (391 times), and when the master closed C-BTC-74000
        and C-BTC-75000 at 03:11:54 and 03:11:58 the engine answered:

            No active follower accounts found.

        Neither close was mirrored. The 10s position reconciler caught both, but
        only after ~4.5 minutes of the follower holding positions the master had
        already exited. It stopped the moment an unrelated deploy restarted the
        process and the snapshot was rebuilt — which is exactly the problem: it
        self-healed by accident, not by design.

        Looked up by the account's ID, which does not change, through the 3s
        account cache — so an ownership change takes effect within 3 seconds
        with no restart. Falls back to the snapshot if the row cannot be read,
        because a transient DB failure must not stop events being stamped.
        """
        master_id = (self.master_account or {}).get("id")
        if master_id:
            try:
                row = account_cache.get(db, master_id)
                if row and row.get("owner_id"):
                    return row["owner_id"]
            except Exception as e:
                logger.warning("Could not refresh master owner: %s", e)
        return (self.master_account or {}).get("owner_id")

    def _master_id(self):
        """WHICH master this listener speaks for.

        owner_id alone used to identify the group, because an owner had exactly
        one master. One owner may now run up to five independent groups, so an
        event that says only "owner X" cannot tell the engine whose followers to
        copy to — it would find every follower that owner holds, across all
        their groups, and mirror one master's fills into another's accounts.

        The account id is stable (unlike the owner, which can change hands), so
        it is read straight from the snapshot.
        """
        return (self.master_account or {}).get("id")

    async def _reconcile_orders(self) -> None:
        if not self.client or not self.master_account:
            return
        # Fetch the master's resting orders across both states (limits rest in
        # 'open', stop/SL/TP in 'pending').
        orders = []
        seen = set()
        try:
            for st in ("open", "pending"):
                for o in await self.client.get_open_orders(state=st):
                    if o.get("id") in seen:
                        continue
                    seen.add(o.get("id"))
                    orders.append(o)
        except Exception as e:
            logger.warning("Reconcile: could not fetch master open orders: %s", e)
            return

        # 1) Re-mirror missing plain limit orders (entries + reduce-only closes).
        pushed = 0
        master_protection = []  # (symbol, stop_order_type) the master currently protects with
        for o in orders:
            order_type = o.get("order_type") or ""
            is_stop = bool(o.get("stop_order_type") or o.get("stop_price"))
            is_bracket = bool(o.get("bracket_order")) or str((o.get("meta_data") or {}).get("order_source") or "").startswith("positions_TP_SL")
            if is_stop and o.get("stop_order_type") and o.get("product_symbol"):
                # Full detail, not just (symbol, type): the copy engine now also
                # PLACES protection a follower is missing, which needs the trigger
                # price and product. Previously it could only cancel orphans, so a
                # follower whose SL/TP mirror ever failed stayed unprotected forever.
                master_protection.append({
                    "master_order_id": str(o.get("id")),
                    "symbol": o.get("product_symbol"),
                    "stop_order_type": o.get("stop_order_type"),
                    "stop_price": o.get("stop_price"),
                    "product_id": o.get("product_id"),
                    "order_type": o.get("order_type") or "market_order",
                    "limit_price": o.get("limit_price"),
                    "trigger": o.get("stop_trigger_method") or "mark_price",
                })
            # Brackets/stops excluded from re-mirror (placed via position-open path;
            # reconciling them could double-place). Plain limits are safe — the copy
            # engine's per-order idempotency guard means this only fills gaps.
            if order_type != "limit_order" or is_stop or is_bracket:
                continue
            if (o.get("state") or "").lower() != "open":
                continue
            # Marked so the copy engine can tell a gap-fill from a live mirror.
            # A place that comes from THIS sweep means the follower did not have
            # the order the master is resting — which is a mismatch the desk
            # wants told, and which was only ever a log line.
            await self._push_order_event(o, "place", source="reconcile")
            pushed += 1
        if pushed:
            logger.info("Reconcile: re-mirrored %d resting limit order(s) for master %s", pushed, self.master_account.get("name"))

        # 2) Sync protection removal: if the master dropped a position's SL/TP, tell
        # the copy engine to cancel the follower's orphan. Scoped to symbols the
        # master still holds, so a flat master (handled by the exit path) is skipped.
        try:
            master_symbols = [
                (p.get("product_symbol") or p.get("symbol"))
                for p in await self.client.get_positions(strict=True)
                if float(p.get("size") or 0) != 0
            ]
            master_symbols = [s for s in master_symbols if s]
        except Exception as e:
            logger.warning("Reconcile: could not fetch master positions for protection sync: %s", e)
            master_symbols = []
        if master_symbols:
            payload = {
                "action": "sync_protection",
                "owner_id": self._owner_id(),
            "master_account_id": self._master_id(),
                "master_protection": master_protection,
                "master_symbols": master_symbols,
            }
            await self.redis.lpush("order_events", json.dumps(payload))

    async def on_order_fill(self, order: dict) -> None:
        """
        Master order lifecycle handler. Routes each event:
          - market-order fill        -> copy as a market order (position/close)
          - resting limit/stop placed -> mirror as a resting order on followers
          - order cancelled           -> cancel the mirrored follower orders
        Limit/stop *fills* are NOT copied again — their mirrored resting orders
        fill on their own (avoids double fills).
        """
        try:
            state = (order.get("state") or "").lower()
            reason = order.get("reason")
            action = (order.get("action") or "").lower()
            order_type = order.get("order_type", "") or ""
            is_stop = bool(order.get("stop_order_type") or order.get("stop_price"))

            logger.info(
                "Master order update: %s %s type=%s state=%s reason=%s action=%s",
                order.get("side"), order.get("product_symbol"),
                order_type, state, reason or "-", action or "-",
            )

            # ---- 1. Fills ----
            if reason == "fill" or state == "filled":
                # Remember, by ORDER ID, that this master order is done.
                #
                # The WS feed runs seconds behind during bursts, so a stale
                # "state=open" event for THIS id can still arrive after the fill.
                # The sizing path treats an arriving event as authoritative that
                # the order is resting, and adds it to the master's resting book
                # on top of the position it has already become — counting the same
                # lots twice. Observed 2026-08-27 on P-BTC-74500-280826: the order
                # filled at 02:18:46, a 7.14s-stale "open" arrived at 02:18:49, and
                # the follower was sized on 5500 lots (2750 position + 2750 phantom
                # resting) instead of 2750 — 62 lots against a target of 31, which
                # the reconciler then had to trim back.
                #
                # The existing staleness guard re-checks the exchange only above
                # STALE_EVENT_RECHECK_SEC (10s); this event was under that bar. An
                # id we have SEEN fill needs no exchange call to be trusted.
                # Only when it is COMPLETELY filled. A first partial fill used to
                # mark it too, and the engine then treated an order still resting
                # 485 of its 500 lots as finished (2026-11-24 07:41 IST,
                # C-BTC-62000): the follower got the 15 that had filled and no
                # resting copy for the rest.
                _unf = order.get("unfilled_size")
                try:
                    _fully = state in ("closed", "filled") or (_unf is not None and float(_unf) <= 0)
                except (TypeError, ValueError):
                    _fully = state in ("closed", "filled")
                if _fully:
                    await self._mark_master_order_filled(order.get("id"))
                if order_type == "market_order" and not is_stop:
                    # Plain market fill -> copy as a market order (entry/close).
                    await self._push_fill_event(order)
                elif is_stop:
                    # A master SL/TP just FILLED. We do NOT force-close followers —
                    # each has its own mirrored (jittered) SL/TP that closes at ~the
                    # same level, and forcing a market close caused wasteful
                    # sell-then-buyback round-trips with bad fills in fast moves.
                    #
                    # Logging that is not enough: the master is now FLAT while the
                    # follower still holds, which to the position reconciler looks
                    # exactly like an orphan to close. Publish the fact so the engine
                    # can mark the leg HANDS-OFF and leave the follower's own stop to
                    # do its job.
                    logger.info("Master stop filled (%s) — marking followers hands-off (their own jittered SL/TP will close it)", order.get("product_symbol"))
                    await self._push_order_event(order, "master_stop_filled")
                else:
                    # Plain limit fill. The follower has its own mirrored limit at
                    # the same price, so we do NOT copy the fill (that would double
                    # up). But this is the moment the 5s clock starts: the master is
                    # now filled, so if the follower's mirror hasn't filled shortly
                    # after, it must be forced through at market or the follower is
                    # left behind (which is exactly how C-BTC-67200 diverged).
                    logger.info(
                        "Master limit filled (%s) — starting follower fill window",
                        order.get("product_symbol"),
                    )
                    await self._push_order_event(order, "master_filled")
                return

            # ---- 2. Cancellation ----
            if state in ("cancelled", "canceled") or (action == "delete" and reason != "fill"):
                await self._push_order_event(order, "cancel")
                return

            # ---- 3. Resting order present (limit / stop) in open/pending ----
            # Mirror it. Deliberately NOT gated on `action`: Delta's orders
            # channel doesn't reliably send create/update, which was silently
            # dropping plain limit ENTRY orders (only bracket SL/TP, placed via
            # the position-open path, were reaching followers). The copy engine
            # is idempotent per (master_order_id, follower), so repeated open/
            # pending updates for the same order don't place duplicates.
            if state in ("open", "pending"):
                if order_type == "limit_order" or is_stop:
                    await self._push_order_event(order, "place")
                return

        except Exception as e:
            logger.error(f"Error handling master order event: {e}", exc_info=True)

    async def _push_fill_event(self, order: dict) -> None:
        """Push a filled market order to Redis for the copy engine."""
        order_id = str(order.get("id"))
        symbol = order.get("product_symbol")
        side_str = order.get("side", "").lower()
        # How much of the order has filled SO FAR, not how big this piece was.
        # A market order can fill in pieces, and Delta sends one update per piece
        # under the same order id; the copy engine copies the difference between
        # this figure and what it has already copied for the id.
        #
        # size - unfilled_size, read before filled_size: on 2026-11-22 order
        # 1704167399 (3000 lots) filled 1 then 2999, and the closing update
        # carried filled_size "2999" with unfilled_size 0. Only size - unfilled
        # reads 3000 there.
        size = self._filled_so_far(order)
        avg_price = float(
            order.get("average_fill_price")
            or order.get("avg_fill_price")
            or order.get("limit_price")
            or 0.0
        )
        if not order_id or not symbol or not side_str or size <= 0:
            logger.error(f"Missing crucial fields in order fill payload: {order}")
            return

        side = TradeSide.buy if side_str == "buy" else TradeSide.sell
        reduce_only = order.get("reduce_only", False)
        close_on_trigger = order.get("close_on_trigger", False)
        trade_type = TradeType.exit if (reduce_only or close_on_trigger) else TradeType.entry

        trade_event = TradeEvent(
            master_trade_id=order_id,
            symbol=symbol,
            side=side,
            quantity=size,
            entry_price=avg_price,
            trade_type=trade_type,
            raw_payload=order,
        )
        logger.info(f"Pushing TradeEvent to Redis queue: {trade_event.master_trade_id}")
        payload = trade_event.dict()
        payload["owner_id"] = self._owner_id()
        payload["master_account_id"] = self._master_id()
        payload["ts"] = time.time()  # detection time, for latency measurement
        await self.redis.lpush("trade_events", json.dumps(payload))

    @staticmethod
    def _filled_so_far(order: dict) -> float:
        """Lots of this order filled in total: size - unfilled_size when the
        payload has both, else filled_size, else size."""
        try:
            if order.get("size") is not None and order.get("unfilled_size") is not None:
                done = float(order["size"]) - float(order["unfilled_size"])
                if done > 0:
                    return done
        except (TypeError, ValueError):
            pass
        return float(order.get("filled_size") or order.get("size") or 0)

    async def _mark_master_order_filled(self, order_id) -> None:
        """Record that a master order id has filled.

        Keyed on the order id and kept for a day — long enough to outlive any
        stale event still in flight, short enough not to accumulate. Best effort:
        a Redis hiccup must never stop a fill from being processed.
        """
        if not order_id or not self.redis:
            return
        try:
            await self.redis.set(master_filled_key(order_id), "1", ex=24 * 3600)
        except Exception as e:
            logger.warning("Could not mark master order %s as filled: %s", order_id, e)

    async def _push_order_event(self, order: dict, action: str,
                                source: str = "live") -> None:
        """Push a resting-order place/cancel event to Redis for the copy engine."""
        payload = {
            "action": action,  # 'place' or 'cancel'
            # 'live' (straight off the master's websocket) or 'reconcile' (the
            # 30s sweep filling a gap). Only the engine's own idempotency guard
            # knows whether a reconcile push actually PLACED anything, so the
            # distinction has to travel with the event.
            "source": source,
            "master_order_id": str(order.get("id")),
            "symbol": order.get("product_symbol"),
            "product_id": order.get("product_id"),
            "side": (order.get("side") or "").lower(),
            "size": float(order.get("size") or 0),
            # Needed to tell a PARTIAL fill from a completed order: Delta sends
            # reason=fill on both, as state=open (more to come) then state=closed.
            # Without these the copy engine cannot know when an order is final, so
            # it cannot confirm what the follower ended up with for it.
            "state": (order.get("state") or "").lower(),
            "unfilled_size": order.get("unfilled_size"),
            "order_type": order.get("order_type") or "limit_order",
            "limit_price": order.get("limit_price"),
            "stop_price": order.get("stop_price"),
            "stop_order_type": order.get("stop_order_type"),
            "stop_trigger_method": order.get("stop_trigger_method"),
            "reduce_only": bool(order.get("reduce_only")),
            # WHEN THE MASTER PLACED IT. The 30s sweep fills gaps and says so,
            # but on its own it cannot tell "the follower never got this" from
            # "the follower is getting it right now" — and it fires 89ms after
            # a live place often enough to matter. See the reconcile alert in
            # copy_engine._mirror_place.
            "master_order_created_at": order.get("created_at"),
            # A bracket order is an SL/TP attached to a position (set via the
            # position TP/SL UI). These need Delta's bracket endpoint, not /v2/orders.
            "is_bracket": bool(order.get("bracket_order")) or str((order.get("meta_data") or {}).get("order_source") or "").startswith("positions_TP_SL"),
            # stop_update / action 'update' => the master EDITED an existing SL/TP.
            "is_update": order.get("reason") == "stop_update" or order.get("action") == "update",
            # Raw reason — the ONLY reliable way to tell a deliberately cancelled
            # stop ("stop_cancel") from one that vanished because it fired
            # ("stop_trigger"). Because follower stops are jittered to a slightly
            # different price, a triggered master stop does NOT mean the follower's
            # has fired, so the two cases must be handled oppositely: propagate a
            # manual cancel, but never strip protection just because the master's
            # leg went away. See _mirror_cancel.
            "reason": order.get("reason"),
            "owner_id": self._owner_id(),
            "master_account_id": self._master_id(),
            "ts": time.time(),  # detection time, for latency measurement
        }
        logger.info(f"Pushing OrderEvent ({action}) to Redis: {payload['master_order_id']} {payload['symbol']}")
        await self.redis.lpush("order_events", json.dumps(payload))

    async def on_position_update(self, position_data: dict) -> None:
        logger.info(f"Master position update received: {position_data}")
        if self.master_account:
            from app.core.position_monitor import position_monitor
            await position_monitor.on_position_update(
                self.master_account["id"],
                self.master_account["name"],
                position_data
            )


trade_listener = TradeListener()


class ListenerManager:
    """Runs one TradeListener per user's master account, so each user's master
    fills copy only into that user's followers (true multi-tenant trading)."""

    def __init__(self) -> None:
        self._listeners: dict = {}  # master_account_id -> TradeListener
        self.redis = None

    async def start_master(self, master_account: dict) -> None:
        aid = master_account["id"]
        await self.stop_master(aid)  # replace any existing
        tl = TradeListener(self.redis)
        try:
            await tl.start(master_account)
            self._listeners[aid] = tl
            logger.info("Listener started for master %s (owner %s)", master_account.get("name"), master_account.get("owner_id"))
        except Exception as e:
            logger.error("Failed to start listener for master %s: %s", master_account.get("name"), e)

    async def stop_master(self, master_account_id: str) -> None:
        tl = self._listeners.pop(master_account_id, None)
        if tl:
            try:
                await tl.stop()
            except Exception as e:
                logger.warning("Error stopping listener %s: %s", master_account_id, e)

    async def stop_all(self) -> None:
        for aid in list(self._listeners.keys()):
            await self.stop_master(aid)

    def is_running(self, master_account_id: str) -> bool:
        return master_account_id in self._listeners

    @property
    def active_count(self) -> int:
        return len(self._listeners)


listener_manager = ListenerManager()

