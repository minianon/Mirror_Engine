import asyncio
import logging
import re
import time
from datetime import datetime, timezone, timedelta, date
from typing import List, Dict
from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from app.database import db
from app.models.position import PositionResponse
from app.services.client_factory import ExchangeClient, client_for
from app.core.auth import get_current_user, CurrentUser, scope_owned, owned_account_or_404

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/positions", tags=["positions"])

# India market operates in IST; used for display and for the daily report's day.
IST = timezone(timedelta(hours=5, minutes=30))

# THE P&L DAY IS AN EXPIRY CYCLE, NOT A CALENDAR DAY.
#
# Delta India's daily BTC options all expire at 12:00 UTC (17:30 IST), and the
# desk trades in that rhythm: a position opened at 18:00 IST belongs to the
# cycle settling the NEXT afternoon, not to the calendar day it was opened on.
# Realised P&L was summed from IST midnight, which cuts straight through the
# middle of a cycle — the evening's trades landed in one day's figure and the
# morning's closes of those same trades in the next.
#
# Desk call, Prathav, 2026-12-01: run it expiry to expiry. So "today" here
# means "since the last 12:00 UTC", and a figure that was split across two
# dates now sits whole in the cycle that produced it.
#
# To go back to a plain UTC day instead, this is the only thing to change.
EXPIRY_UTC_HOUR = 12


def _pnl_cycle_start(now_utc: datetime | None = None) -> datetime:
    """Start of the current P&L cycle: the most recent 12:00 UTC expiry."""
    now = now_utc or datetime.now(timezone.utc)
    todays = now.replace(hour=EXPIRY_UTC_HOUR, minute=0, second=0, microsecond=0)
    return todays if now >= todays else todays - timedelta(days=1)
# Ledger entry types that make up realized trading PnL for the day on Delta India.
# 'cashflow' = realized PnL booked when a trade closes, 'settlement' = options
# expiry settlement, 'commission' = trading fees (negative), 'funding' = perp funding.
# Deposits/withdrawals use their own types and are intentionally excluded.
_REALIZED_PNL_TYPES = {"cashflow", "settlement", "commission", "funding", "pnl"}


async def _realized_pnl_today(client: ExchangeClient) -> tuple[float, float, float]:
    """Realised P&L booked this EXPIRY CYCLE, as (net, gross cashflow, fees).

    The window runs from the last 12:00 UTC expiry to now — see
    _pnl_cycle_start for why that, and not an IST calendar day.

    `net` is every counted ledger type summed — cashflow, settlement,
    commission, funding, pnl — so it already has the day's fees taken out of
    it. `gross` is the `cashflow` entries alone: what the closes made before
    commission and funding.

    `fees` is commission and funding summed DIRECTLY, not `gross - net`.
    That subtraction is only the fees when every counted entry is either a
    close or a fee, and it is not: an account whose P&L came from SETTLEMENT
    (options expiring, nothing closed) has a gross of 0 against a positive
    net, and the difference then reads as a fee GAIN. On 2026-12-01 the
    `Tushar` account was exactly that shape -- +36.28 realised, 0 cashflow --
    and the derived figure would have shown +36.28 of "fees". Summing the
    commission and funding entries themselves cannot produce that.

    All three come from the SAME pass over the SAME ledger read. Deriving one
    from the other later, from two readings taken at different moments, would
    make a figure that should only move when a trade closes jitter on every
    refresh.
    """
    start_utc = _pnl_cycle_start()
    start_us = int(start_utc.timestamp() * 1_000_000)
    total = 0.0
    cashflow = 0.0
    fees = 0.0
    try:
        txns = await client.get_wallet_transactions(start_time_us=start_us)
        for tx in txns:
            ttype = (tx.get("transaction_type") or "").lower()
            if ttype not in _REALIZED_PNL_TYPES:
                continue
            # Only count the USD/USDT settlement asset (Delta India labels it "USD").
            asset = tx.get("asset_symbol")
            if asset and asset not in ("USD", "USDT"):
                continue
            # Safety filter on created_at in case start_time isn't honored.
            ca = tx.get("created_at")
            if ca:
                try:
                    when = datetime.fromisoformat(str(ca).replace("Z", "+00:00"))
                    if when.tzinfo is None:
                        when = when.replace(tzinfo=timezone.utc)
                    if when < start_utc:
                        continue
                except Exception:
                    pass
            amt = float(tx.get("amount") or 0)
            total += amt
            # The gross half: trading closes only. NOT "everything except
            # commission" — settlement and funding are real P&L but are not
            # trading gains, and folding them in would make the difference
            # between gross and net stop meaning "what the day cost".
            if ttype == "cashflow":
                cashflow += amt
            # What the cycle's trading COST, counted as itself. Commission is
            # negative; funding may be either way round, and is a carry cost
            # in the same sense, so the pair is what "fees" means on screen.
            elif ttype in ("commission", "funding"):
                fees += amt
    except Exception as e:
        logger.warning(f"Could not fetch realized PnL: {e}")
    return total, cashflow, fees


def _num(v):
    """Coerce to float or None (mirrors the frontend's tolerant num())."""
    if v is None or v == "":
        return None
    try:
        f = float(v)
        return f
    except (TypeError, ValueError):
        return None


def _prod(o: dict) -> dict:
    """Minimal product spec the live tables read — contract_value + underlying."""
    p = o.get("product") or {}
    ua = p.get("underlying_asset") or {}
    return {
        "contract_value": _num(p.get("contract_value")),
        "underlying_asset": {"symbol": ua.get("symbol")},
    }


async def _spot_map(client: ExchangeClient) -> dict:
    """Underlying index/spot per asset (BTC, ETH) for computing option notional.

    Fetched from Delta's public perpetual tickers. Best-effort — on any failure
    the map is empty and the frontend simply renders "—" for the Notional column.
    """
    out: dict = {}
    for underlying, ticker in (("BTC", "BTCUSD"), ("ETH", "ETHUSD")):
        try:
            t = await client.get_ticker(ticker)
            spot = _num(t.get("spot_price")) or _num(t.get("mark_price")) or _num(t.get("close"))
            if spot is not None:
                out[underlying] = spot
        except Exception:
            continue
    return out


def _spot_for(row: dict, spots: dict):
    """Spot index for a row, keyed by its underlying asset (default BTC)."""
    prod = row.get("product") or {}
    ua = (prod.get("underlying_asset") or {}).get("symbol") or "BTC"
    return spots.get(ua) or spots.get("BTC")


def _format_live_position(account_id: str, account_name: str, pos: dict) -> dict | None:
    """Convert a raw Delta position payload into the API response shape.

    Returns None if the position has zero size (closed) so it is omitted.
    """
    symbol = pos.get("product_symbol") or pos.get("symbol")
    if not symbol:
        return None

    raw_size = float(pos.get("size") or pos.get("quantity") or 0.0)
    if raw_size == 0:
        return None  # closed position — don't show

    # Side: explicit field wins, else sign of size
    explicit_side = pos.get("side")
    if explicit_side and str(explicit_side).lower() in ("long", "short", "buy", "sell"):
        s = str(explicit_side).lower()
        side = "long" if s in ("long", "buy") else "short"
    else:
        side = "long" if raw_size >= 0 else "short"

    qty = abs(raw_size)
    entry_price = float(pos.get("entry_price") or 0.0)
    current_price = float(pos.get("mark_price") or pos.get("current_price") or entry_price)

    # Mark-to-market PnL computed live from the mark price. This matches the
    # value Delta's own web UI shows (its UPNL column). NOTE: Delta's API
    # `unrealized_pnl` field is NOT the MTM PnL for options — it disagrees with
    # the UI — so we deliberately do not use it.
    # contract_value lives under the nested product spec (e.g. 0.001 for BTC options).
    product = pos.get("product") or {}
    multiplier = float(
        product.get("contract_value")
        or pos.get("contract_value")
        or (0.001 if ("-C-" in symbol or "-P-" in symbol or symbol.startswith("C-") or symbol.startswith("P-")) else 1.0)
    )
    if side == "long":
        unrealized_pnl = (current_price - entry_price) * qty * multiplier
    else:
        unrealized_pnl = (entry_price - current_price) * qty * multiplier

    sl_price = float(pos.get("stop_loss_price")) if pos.get("stop_loss_price") else None
    tp_price = float(pos.get("take_profit_price")) if pos.get("take_profit_price") else None

    return {
        "id": f"{account_id}-{symbol}",
        "account_id": account_id,
        "account_name": account_name,
        "symbol": symbol,
        "side": side,
        "quantity": qty,
        "entry_price": entry_price,
        "current_price": current_price,
        "unrealized_pnl": unrealized_pnl,
        # Premium in or out on this leg: Delta's own figure where it has one,
        # else entry premium with the SIGN OF THE POSITION -- short (negative
        # size) sold the premium, so cash came IN. Served here as well as on
        # the live view because the dashboard totals cashflow per account,
        # group and owner off this list, and a total that cannot see the same
        # number as the row under it is how the two stop agreeing.
        "realized_cashflow": (
            float(pos.get("realized_cashflow"))
            if pos.get("realized_cashflow") is not None
            else (float(pos.get("cashflow"))
                  if pos.get("cashflow") is not None
                  else -(raw_size * multiplier * entry_price))
        ),
        "sl_price": sl_price,
        "tp_price": tp_price,
        "sync_status": "synced",
        "last_synced_at": None,
        "created_at": pos.get("created_at"),
    }


# ONE LIVE READ PER ACCOUNT PER TICK, SHARED BY EVERY VIEWER.
#
# /api/positions reads the exchange for EVERY account on EVERY request, and the
# dashboard polls it about once a second. On 2026-11-30 that was 72,782 requests
# in twenty hours, fanning out to 677,940 calls to /v2/positions/margined —
# 9.4 per second, and 47% of all outbound traffic the backend made. Each one
# also built a fresh HTTPS client and tore it down, so most of those were TLS
# handshakes.
#
# None of it is work the desk asked for: every open tab, and every viewer,
# multiplies it. What it cost is the copy engine, which shares this event loop.
# During those bursts the exchange's own websocket events were arriving 1-2s
# stale ("[WSLAG] orders event 2.06s stale at processing") and order mirrors
# that normally start in 0.03s were starting 10-12s late.
#
# So: a short shared cache, plus single-flight so simultaneous pollers join one
# read instead of starting their own. Two seconds is below the 4s background
# position poller, so the view is no less current than the data behind it.
#
# Deliberately scoped to the VIEW. The copy engine has its own clients and its
# own freshness rules (_live_signed_fresh, _master_position_signed(fresh=True)),
# and the background sync uses _sync_accounts — none of them come through here,
# so nothing that decides a trade can be served a cached position.
_POS_TTL = 2.0
_pos_cache: dict = {}        # account_id -> (positions, fetched_at)
_pos_inflight: dict = {}     # account_id -> asyncio.Task


async def _read_account_positions(acc: dict) -> List[dict]:
    """The actual exchange read. One of these runs at a time per account."""
    client = client_for(acc)
    try:
        live = await client.get_positions()
        out = []
        for pos in live:
            formatted = _format_live_position(acc["id"], acc["name"], pos)
            if formatted:
                out.append(formatted)
        _pos_cache[str(acc["id"])] = (out, time.time())
        return out
    except Exception as e:
        logger.warning(f"Failed to fetch live positions for {acc['name']}: {e}")
        # [] on failure, as before. Serving a stale book here would show a
        # position that may already be closed, and this view is what someone
        # looks at to decide whether to intervene by hand.
        return []
    finally:
        await client.close()


async def _fetch_account_positions(acc: dict) -> List[dict]:
    """Live positions for one account, at most one exchange read per _POS_TTL."""
    aid = str(acc.get("id"))
    hit = _pos_cache.get(aid)
    if hit and (time.time() - hit[1]) < _POS_TTL:
        return hit[0]
    task = _pos_inflight.get(aid)
    if task is None or task.done():
        task = asyncio.create_task(_read_account_positions(acc))
        _pos_inflight[aid] = task
    try:
        # shield: a viewer who navigates away mid-request must not cancel the
        # read that the other viewers waiting on it are about to receive.
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        raise
    except Exception:
        return []


@router.get("", response_model=List[PositionResponse])
async def list_positions(user: CurrentUser = Depends(get_current_user)):
    """List open positions for the caller's accounts, fetched LIVE from Delta.

    Reads directly from the exchange (not the DB) so the view always matches
    exactly what Delta shows, with no flicker from background writers.
    """
    try:
        acc_res = scope_owned(db.table("accounts").select("*"), user).execute()
        accounts = acc_res.data or []
        if not accounts:
            return []

        results = await asyncio.gather(
            *[_fetch_account_positions(acc) for acc in accounts],
            return_exceptions=True,
        )

        positions = []
        for r in results:
            if isinstance(r, list):
                positions.extend(r)

        positions.sort(key=lambda x: (x["account_name"], x["symbol"]))
        return positions
    except Exception as e:
        logger.error(f"Error querying positions: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/sync-status")
async def get_sync_status(user: CurrentUser = Depends(get_current_user)) -> Dict[str, int]:
    """Retrieve summary of master vs followers position synchronization states."""
    try:
        res = scope_owned(db.table("positions").select("sync_status"), user).execute()
        positions = res.data or []
        
        # Calculate status counts
        total = len(positions)
        synced = sum(1 for p in positions if p.get("sync_status") == "synced")
        out_of_sync = sum(1 for p in positions if p.get("sync_status") == "out_of_sync")
        unknown = sum(1 for p in positions if p.get("sync_status") == "unknown" or p.get("sync_status") is None)
        
        return {
            "total": total,
            "synced": synced,
            "out_of_sync": out_of_sync,
            "unknown": unknown
        }
    except Exception as e:
        logger.error(f"Error checking position sync stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/{account_id}", response_model=List[PositionResponse])
async def list_account_positions(account_id: str, user: CurrentUser = Depends(get_current_user)):
    """List open positions specifically for one account (must be owned)."""
    try:
        owned_account_or_404(account_id, user)
        res = db.table("positions").select("*, accounts(name)").eq("account_id", account_id).execute()
        positions = res.data or []
        
        formatted = []
        for pos in positions:
            acc_info = pos.get("accounts") or {}
            acc_name = acc_info.get("name") or "Unknown"
            
            formatted.append({
                "id": pos.get("id"),
                "account_id": pos.get("account_id"),
                "account_name": acc_name,
                "symbol": pos.get("symbol"),
                "side": pos.get("side"),
                "quantity": float(pos.get("quantity", 0)),
                "entry_price": float(pos.get("entry_price", 0)),
                "current_price": float(pos.get("current_price") or pos.get("entry_price") or 0),
                "unrealized_pnl": float(pos.get("unrealized_pnl") or 0),
                "sl_price": pos.get("sl_price"),
                "tp_price": pos.get("tp_price"),
                "sync_status": pos.get("sync_status", "unknown"),
                "last_synced_at": pos.get("last_synced_at"),
                # created_at = first DB write time (use created_at if available, else updated_at as proxy)
                "created_at": pos.get("created_at") or pos.get("updated_at")
            })
            
        return formatted
    except Exception as e:
        logger.error(f"Error querying positions for account {account_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# Delta option symbols end in the expiry as DDMMYY (e.g. C-BTC-67000-280726).
_EXPIRY_RE = re.compile(r"-(\d{6})$")


def _expired_symbol(symbol: str, today=None) -> bool:
    """True when this contract's expiry is in the past.

    A position row is only deleted when Delta sends an explicit size of 0. A
    contract that simply EXPIRES never sends one — it just stops appearing — so
    its row sat in the table forever. Ten of them had accumulated by 2026-11-14,
    the oldest last updated in July, and that table is what the sync check reads.

    Pruning against "symbols Delta returned this cycle" would be the obvious fix
    and is a trap: get_positions() swallows its errors and returns [], so one
    failed call would look like "no positions anywhere" and wipe every row.
    Expiry is decided by the calendar instead, which cannot be wrong about it.
    """
    m = _EXPIRY_RE.search(symbol or "")
    if not m:
        return False            # perpetuals and anything unparseable: never prune
    d = m.group(1)
    try:
        exp = date(2000 + int(d[4:6]), int(d[2:4]), int(d[0:2]))
    except ValueError:
        return False
    return exp < (today or date.today())


def _prune_expired_positions(account_id: str) -> int:
    """Drop this account's position rows for contracts that have expired."""
    try:
        rows = (db.table("positions").select("id, symbol")
                .eq("account_id", account_id).execute().data) or []
        dead = [r["id"] for r in rows if _expired_symbol(r.get("symbol"))]
        if dead:
            db.table("positions").delete().in_("id", dead).execute()
            logger.info("Pruned %d expired position row(s) for account %s",
                        len(dead), account_id)
        return len(dead)
    except Exception as e:
        # Housekeeping must never break a sync.
        logger.warning("Could not prune expired positions for %s: %s", account_id, e)
        return 0


async def _sync_accounts(accounts: list) -> list:
    """Sync live balance + positions for the given accounts into the DB."""
    sync_results = []
    if True:
        for acc in accounts:
            client = client_for(acc)
            try:
                # 1. Fetch and update live wallet balance for the account
                try:
                    wallet = await client.get_wallet()
                    # Parse balances: Delta API returns a list of balances per asset (e.g. USDT, BTC)
                    # We will sum them or fetch the main margin asset (USDT).
                    balances_list = wallet.get("result", wallet) if isinstance(wallet, dict) else wallet
                    if isinstance(balances_list, list):
                        # Delta India returns one row per asset, keyed `asset_symbol`
                        # (NOT `asset`) and carrying `available_balance` (NOT
                        # `available_margin`). The old lookup matched
                        # `asset == "USDT"`, which never matches, and then fell back
                        # to balances_list[0] — i.e. it depended on the settlement
                        # asset happening to be first in the list. Everything else
                        # (REF_USD, INR, BTC, …) has a zero balance, so any change in
                        # ordering wrote balance=0 over a good value.
                        #
                        # That zero is dangerous well beyond the dashboard: the
                        # auto_ratio sizing divides by the master's balance, and a 0
                        # there used to fall back to copying the master 1:1 (a 610-lot
                        # target on a 70 USD account, observed 2026-08-02).
                        settle = next(
                            (b for b in balances_list
                             if (b.get("asset_symbol") or b.get("asset")) in ("USD", "USDT")),
                            None,
                        )
                        if settle:
                            balance_val = float(settle.get("balance") or 0.0)
                            avail_margin = float(
                                settle.get("available_balance")
                                or settle.get("available_margin")
                                or balance_val
                            )
                            # Never overwrite a known-good balance with 0. A zero here
                            # is far more likely to be a bad read than a real wipeout,
                            # and the cost of believing it is mis-sizing every copy.
                            prev = float(acc.get("balance") or 0.0)
                            if balance_val <= 0 and prev > 0:
                                logger.warning(
                                    f"Ignoring zero balance read for {acc['name']} "
                                    f"(stored {prev}) — keeping the previous value"
                                )
                            else:
                                db.table("accounts").update({
                                    "balance": balance_val,
                                    "available_margin": avail_margin,
                                }).eq("id", acc["id"]).execute()
                                logger.info(f"Updated live balance for {acc['name']}: bal={balance_val}, margin={avail_margin}")
                        else:
                            logger.warning(
                                f"No USD/USDT settlement balance for {acc['name']} in "
                                f"{[b.get('asset_symbol') for b in balances_list]} — balance left unchanged"
                            )
                except Exception as bal_err:
                    logger.warning(f"Failed to fetch wallet balance for {acc['name']}: {bal_err}")

                live_positions = await client.get_positions()

                # Accumulate live unrealized PnL as "today's PnL" (intraday MTM).
                today_pnl = 0.0
                for pos in live_positions:
                    symbol = pos.get("product_symbol") or pos.get("symbol")
                    if not symbol:
                        continue

                    fmt = _format_live_position(acc["id"], acc["name"], pos)
                    if fmt:
                        today_pnl += float(fmt.get("unrealized_pnl") or 0.0)

                    from app.core.position_monitor import position_monitor
                    await position_monitor.on_position_update(
                        account_id=acc["id"],
                        account_name=acc["name"],
                        position_data=pos
                    )

                # Expired contracts never send a closing update, so their rows
                # would otherwise live forever. Calendar-based, so a failed
                # position fetch cannot cause a mass delete.
                _prune_expired_positions(acc["id"])

                # Add realized PnL booked today (closed trades) so the figure
                # survives closing positions — "today's PnL" = realized + unrealized.
                realized_today, cashflow_today, fees_today = await _realized_pnl_today(client)
                today_pnl += realized_today

                # Both halves, written by the same pass. The screen used to
                # show today_pnl beside the unrealised total, which double
                # counts — the second is already inside the first. Deriving
                # the realised half on the client by subtracting would mean
                # subtracting two readings taken at different moments, so a
                # figure that only moves when a trade closes would jitter on
                # every refresh. Here the two agree by construction.
                try:
                    db.table("accounts").update({
                        "today_pnl": round(today_pnl, 2),
                        "realized_pnl_today": round(realized_today, 2),
                        "cashflow_today": round(cashflow_today, 2),
                        "fees_today": round(fees_today, 2),
                    }).eq("id", acc["id"]).execute()
                except Exception as col_err:
                    # realized_pnl_today arrives with migration 007. If the code
                    # is deployed before the migration is run, this write would
                    # fail on the unknown column and take the whole position
                    # sync down with it — today_pnl would stop updating and the
                    # dashboard would quietly freeze. Deployment order is not
                    # worth an outage, so fall back to the old shape.
                    # These columns arrive with migrations 007, 009 and 010. Deployed
                    # before either is run, this write would fail on the unknown
                    # column and take the whole position sync down with it —
                    # today_pnl would stop updating and the dashboard would
                    # quietly freeze. Deployment order is not worth an outage,
                    # so step back one shape at a time.
                    logger.warning(
                        "cashflow_today/fees_today/realized_pnl_today not written "
                        "for %s (%s); run migrations 007, 009 and 010.",
                        acc.get("name"), col_err)
                    try:
                        db.table("accounts").update({
                            "today_pnl": round(today_pnl, 2),
                            "realized_pnl_today": round(realized_today, 2),
                        }).eq("id", acc["id"]).execute()
                    except Exception:
                        db.table("accounts").update(
                            {"today_pnl": round(today_pnl, 2)}).eq("id", acc["id"]).execute()

                # Deletion is intentionally omitted here.
                # WebSocket handles position closes (size=0 messages) in real time.
                # Inferring closure from REST absence causes flickering when the API
                # partially fails (e.g. options endpoint 400s).
                
                sync_results.append({"account_name": acc["name"], "status": "success", "positions_count": len(live_positions)})
            except Exception as e:
                logger.error(f"Failed to sync live positions for account {acc['name']}: {e}")
                sync_results.append({"account_name": acc["name"], "status": "failed", "error": str(e)})
            finally:
                await client.close()
    return sync_results


async def sync_live_positions():
    """Internal: sync ALL active accounts (used by the background poller/startup)."""
    acc_res = db.table("accounts").select("*").eq("status", "active").execute()
    return {"success": True, "results": await _sync_accounts(acc_res.data or [])}


@router.post("/sync-live")
async def sync_live_endpoint(user: CurrentUser = Depends(get_current_user)):
    """Sync the caller's active accounts (admins: all)."""
    try:
        acc_res = scope_owned(db.table("accounts").select("*"), user).eq("status", "active").execute()
        return {"success": True, "results": await _sync_accounts(acc_res.data or [])}
    except Exception as e:
        logger.error(f"Error in sync-live: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# ---------------------------------------------------------------------------
# Live Delta view (per account) — the exact raw fields the Delta-style tables
# read, so every account (master + followers) renders identical columns.
# ---------------------------------------------------------------------------

def _enrich_order(o: dict, spots: dict) -> dict:
    """Open / stop order → the fields the Open Orders + Stop Orders tables read."""
    return {
        "id": o.get("id"),
        "client_order_id": o.get("client_order_id"),
        "product_symbol": o.get("product_symbol"),
        "product_id": o.get("product_id"),
        "side": o.get("side"),
        "size": _num(o.get("size")),
        "unfilled_size": _num(o.get("unfilled_size")),
        "order_type": o.get("order_type"),
        "reduce_only": bool(o.get("reduce_only")),
        "limit_price": _num(o.get("limit_price")),
        "average_fill_price": _num(o.get("average_fill_price")),
        "stop_price": _num(o.get("stop_price")),
        "stop_order_type": o.get("stop_order_type"),
        "stop_trigger_method": o.get("stop_trigger_method"),
        "bracket_order": o.get("bracket_order"),
        "bracket_take_profit_price": _num(o.get("bracket_take_profit_price")),
        "bracket_stop_loss_price": _num(o.get("bracket_stop_loss_price")),
        "state": o.get("state"),
        "created_at": o.get("created_at"),
        "product": _prod(o),
        "spot_price": _spot_for(o, spots),
    }


def _enrich_history(o: dict, spots: dict) -> dict:
    """Past order → the fields the Order History table reads."""
    meta = o.get("meta_data") or {}
    return {
        "id": o.get("id"),
        "client_order_id": o.get("client_order_id"),
        "product_symbol": o.get("product_symbol"),
        "product_id": o.get("product_id"),
        "side": o.get("side"),
        "size": _num(o.get("size")),
        "unfilled_size": _num(o.get("unfilled_size")),
        "order_type": o.get("order_type"),
        "reduce_only": bool(o.get("reduce_only")),
        "limit_price": _num(o.get("limit_price")),
        "average_fill_price": _num(o.get("average_fill_price")),
        "stop_price": _num(o.get("stop_price")),
        "stop_order_type": o.get("stop_order_type"),
        "bracket_order": o.get("bracket_order"),
        "bracket_take_profit_price": _num(o.get("bracket_take_profit_price")),
        "bracket_stop_loss_price": _num(o.get("bracket_stop_loss_price")),
        "state": o.get("state"),
        "cancellation_reason": o.get("cancellation_reason") or o.get("reason"),
        "realized_pnl": _num(o.get("realized_pnl") or o.get("realised_pnl")),
        "meta_data": {
            "pnl": _num(meta.get("pnl")),
            "order_size": _num(meta.get("order_size")),
            "order_type": meta.get("order_type"),
        },
        "created_at": o.get("created_at"),
        "updated_at": o.get("updated_at"),
        "product": _prod(o),
        "spot_price": _spot_for(o, spots),
    }


def _enrich_fill(f: dict) -> dict:
    """Trade fill → the fields the Fills table reads."""
    meta = f.get("meta_data") or {}
    return {
        "id": f.get("id") or f.get("fill_id"),
        "order_id": f.get("order_id"),
        "product_symbol": f.get("product_symbol"),
        "side": f.get("side"),
        "size": _num(f.get("size")),
        "price": _num(f.get("price")),
        "notional": _num(f.get("notional")),
        "fill_type": f.get("fill_type"),
        "role": f.get("role"),  # maker / taker
        "commission": _num(f.get("commission")),
        "meta_data": {
            "order_size": _num(meta.get("order_size")),
            "order_type": meta.get("order_type"),
        },
        "created_at": f.get("created_at"),
        "product": _prod(f),
    }


def _enrich_position(p: dict, spots: dict) -> dict:
    """Open position → the fields the Positions + Risk & Margin tables read."""
    sz = _num(p.get("size")) or 0
    return {
        "product_symbol": p.get("product_symbol") or p.get("symbol"),
        "product_id": p.get("product_id"),
        "size": sz,  # signed (negative = short)
        "side": "long" if sz > 0 else "short",
        "entry_price": _num(p.get("entry_price")),
        "mark_price": _num(p.get("mark_price")),
        "margin": _num(p.get("margin")),
        "liquidation_price": _num(p.get("liquidation_price")),
        "bankruptcy_price": _num(p.get("bankruptcy_price")),
        "unrealized_pnl": _num(p.get("unrealized_pnl") or p.get("unrealised_pnl")),
        "realized_cashflow": _num(p.get("realized_cashflow") or p.get("cashflow")),
        "adl_level": p.get("adl_level"),
        "product": _prod(p),
        "spot_price": _spot_for(p, spots),
    }


async def _fetch_account_live_view(acc: dict) -> dict:
    """Full live Delta view for one account: orders, order history, fills and
    per-position risk — enriched with the exact raw fields the Delta-style
    tables render. Each section is best-effort so one failure doesn't blank the
    rest. One Delta client + one spot lookup shared across all sections."""
    client = client_for(acc)
    orders: list = []
    history: list = []
    fills: list = []
    risk: list = []
    try:
        spots = await _spot_map(client)

        # Resting orders — plain limits rest in "open", stop/SL/TP in "pending".
        try:
            seen_ids = set()
            raw_orders = []
            for st in ("open", "pending"):
                try:
                    for o in await client.get_open_orders(state=st):
                        oid = o.get("id")
                        if oid in seen_ids:
                            continue
                        seen_ids.add(oid)
                        raw_orders.append(o)
                except Exception as e:
                    logger.warning(f"Failed to fetch {st} orders for {acc.get('name')}: {e}")
            orders = [_enrich_order(o, spots) for o in raw_orders]
            orders.sort(key=lambda x: x.get("created_at") or "", reverse=True)
        except Exception as e:
            logger.warning(f"Open orders failed for {acc.get('name')}: {e}")

        try:
            history = [_enrich_history(o, spots) for o in await client.get_order_history(page_size=50)]
            history.sort(key=lambda x: (x.get("updated_at") or x.get("created_at") or ""), reverse=True)
        except Exception as e:
            logger.warning(f"Order history failed for {acc.get('name')}: {e}")

        try:
            fills = [_enrich_fill(f) for f in await client.get_fills(page_size=50)]
            fills.sort(key=lambda x: x.get("created_at") or "", reverse=True)
        except Exception as e:
            logger.warning(f"Fills failed for {acc.get('name')}: {e}")

        try:
            risk = [_enrich_position(p, spots) for p in await client.get_positions() if (_num(p.get("size")) or 0) != 0]
            risk.sort(key=lambda x: x.get("product_symbol") or "")
        except Exception as e:
            logger.warning(f"Risk failed for {acc.get('name')}: {e}")
    finally:
        await client.close()
    return {"orders": orders, "history": history, "fills": fills, "risk": risk}


@router.get("/{account_id}/live-view")
async def get_account_live_view(account_id: str, user: CurrentUser = Depends(get_current_user)):
    """Full live Delta view (orders / stop orders / fills / history / risk) for
    one owned account. Admins may view any account. Powers the Delta-style tabs
    for master AND follower accounts alike."""
    try:
        acc = owned_account_or_404(account_id, user)
        return await _fetch_account_live_view(acc)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching live view for account {account_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


class ClosePositionIn(BaseModel):
    symbol: str


@router.post("/{account_id}/close")
async def close_position(account_id: str, body: ClosePositionIn,
                         user: CurrentUser = Depends(get_current_user)):
    """Flatten one position on one account, from the dashboard.

    Until now the only way to close a copied position was the exchange UI, which
    means leaving the tool that knows which accounts are paired to go and do it
    by hand on each one.

    Deliberately narrow:

    * REDUCE-ONLY, always. The order can only shrink an existing position, never
      open or flip one. A stale screen showing a position that has already gone
      therefore closes nothing rather than opening the opposite side.
    * Size is read from the EXCHANGE at the moment of the click, not taken from
      the request. The caller says WHICH position; it does not get to say how
      much, so a stale quantity on screen cannot over-close.
    * One account, one symbol. Closing the master does NOT close its followers —
      the engine mirrors the master's exit on its own, through the same path as
      any other exit, and short-circuiting that here would race it.

    Owner-scoped via owned_account_or_404, so an admin can close any account's
    position and a user can only close their own.
    """
    acc = owned_account_or_404(account_id, user)
    symbol = (body.symbol or "").strip()
    if not symbol:
        raise HTTPException(status_code=400, detail="Symbol is required.")

    client = client_for(acc)
    try:
        positions = await client.get_positions()
    except Exception as e:
        logger.error("close_position: could not read positions for %s: %s", acc.get("name"), e)
        raise HTTPException(status_code=502, detail=f"Could not read the position: {e}")

    live = next((p for p in positions
                 if (p.get("product_symbol") or p.get("symbol")) == symbol
                 and float(p.get("size") or 0) != 0), None)
    if live is None:
        # Already flat. Not an error worth shouting about — the screen was just
        # a moment behind.
        return {"success": True, "closed": 0, "message": f"{symbol} is already closed."}

    size = float(live.get("size") or 0)
    side = "sell" if size > 0 else "buy"      # close by trading the other way
    qty = int(abs(size))
    try:
        resp = await client.place_order(
            symbol=symbol, side=side, size=qty,
            order_type="market_order", reduce_only=True,
        )
    except Exception as e:
        logger.error("close_position: order failed for %s %s: %s", acc.get("name"), symbol, e)
        raise HTTPException(status_code=502, detail=f"Close order was rejected: {e}")

    result = resp.get("result", resp) if isinstance(resp, dict) else {}
    logger.info("Dashboard close: %s %s %s %s (order %s)",
                acc.get("name"), side, qty, symbol, result.get("id"))
    return {"success": True, "closed": qty, "side": side,
            "order_id": result.get("id"), "message": f"Closing {qty} of {symbol}."}
