"""
DeltaClient — fully async client for the Delta Exchange REST + WebSocket APIs.

Authentication uses HMAC-SHA256 signed headers as documented at:
https://docs.delta.exchange/#authentication
"""

import asyncio
import hashlib
import hmac
import json
import logging
import time
from typing import Callable, Awaitable, Optional

import httpx
import websockets
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK

from app.config import settings

logger = logging.getLogger(__name__)

OnFillCallback = Callable[[dict], Awaitable[None]]
OnPositionCallback = Callable[[dict], Awaitable[None]]


class DeltaClient:
    """Async client for Delta Exchange.  One instance per account."""

    def __init__(self, api_key: str, api_secret: str, environment: str = "demo") -> None:
        # Secrets are stored encrypted at rest; decrypt transparently on use.
        # decrypt() is a no-op for legacy plaintext values.
        from app.core.crypto import decrypt
        self.api_key = decrypt(api_key)
        self.api_secret = decrypt(api_secret)
        self.environment = environment
        self.rest_url = (
            settings.DELTA_DEMO_REST_URL if environment == "demo" else settings.DELTA_LIVE_REST_URL
        )
        self.ws_url = (
            settings.DELTA_DEMO_WS_URL if environment == "demo" else settings.DELTA_LIVE_WS_URL
        )
        self._client = httpx.AsyncClient(timeout=10.0)
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._ws_task: Optional[asyncio.Task] = None
        self._on_fill: Optional[OnFillCallback] = None
        self._on_position: Optional[OnPositionCallback] = None
        self._running = False
        # Decouple socket reading from processing: the read loop drains the
        # socket instantly into these queues; a worker processes them, taking
        # FILLS first so a real trade never waits behind the order-churn flood.
        self._fill_q: asyncio.Queue = asyncio.Queue()
        self._other_q: asyncio.Queue = asyncio.Queue()
        self._worker_task: Optional[asyncio.Task] = None
        self._OTHER_Q_MAX = 1000  # cap order-churn backlog to bound memory

    # ------------------------------------------------------------------
    # Auth helpers
    # ------------------------------------------------------------------

    def _generate_signature(self, method: str, path: str, body: str = "") -> tuple[str, str]:
        """Return (timestamp, hex-signature) for a request."""
        timestamp = str(int(time.time()))
        message = method + timestamp + path + body
        signature = hmac.new(
            self.api_secret.encode(), message.encode(), hashlib.sha256
        ).hexdigest()
        return timestamp, signature

    def _get_headers(self, method: str, path: str, body: str = "") -> dict:
        timestamp, signature = self._generate_signature(method, path, body)
        return {
            "api-key": self.api_key,
            "timestamp": timestamp,
            "signature": signature,
            "Content-Type": "application/json",
            "User-Agent": "delta-copy-trader/1.0",
        }

    # ------------------------------------------------------------------
    # REST methods
    # ------------------------------------------------------------------

    async def get_wallet(self) -> dict:
        """Fetch wallet / margin balances."""
        path = "/v2/wallet/balances"
        headers = self._get_headers("GET", path)
        resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
        resp.raise_for_status()
        return resp.json()

    async def _get_json(self, path: str) -> dict | list | None:
        """Signed GET returning the parsed body, or None on a non-200/error."""
        resp = await self._client.get(
            f"{self.rest_url}{path}", headers=self._get_headers("GET", path)
        )
        if resp.status_code != 200:
            logger.warning(f"GET {path} returned {resp.status_code}: {resp.text[:200]}")
            return None
        return resp.json()

    async def get_positions(self, strict: bool = False) -> list:
        """Fetch all open positions. /v2/positions/margined returns them all —
        BTC options included, which is what this desk trades.

        There used to be a second, sequential call to
        `/v2/positions?product_types=put_options,call_options`. Delta rejects
        that URL outright ("one out of product_id or underlying_asset_symbol is
        required"), and the old code only read the body `if status_code == 200`
        with no else branch — so it had been 400ing on every single position read,
        silently, and contributing nothing. It cost a full round-trip in front of
        each read, and the exit path reads positions up to three times (master
        signed, master remaining, follower held) before it places an order.

        Proof it was dead rather than load-bearing: the positions table is
        populated from this method and holds option symbols
        (e.g. C-BTC-81400-260826), so the margined endpoint is already returning
        them."""
        try:
            res = await self._get_json("/v2/positions/margined")
        except Exception as e:
            logger.warning(f"Could not fetch positions: {e}")
            if strict:
                raise
            return []
        if res is None:
            # A non-200 is NOT "this account holds nothing". Callers that act on
            # the answer must be able to tell the difference: an empty book says
            # the master is flat, which is the one reading that makes the engine
            # close a follower's entire position. strict=True raises instead.
            if strict:
                raise RuntimeError("positions read failed (non-200 from Delta)")
            return []
        rows = res.get("result", []) if isinstance(res, dict) else res
        return list(rows or [])

    async def get_order_history(self, page_size: int = 50) -> list:
        """Fetch recent closed/cancelled orders (order history)."""
        path = f"/v2/orders/history?page_size={page_size}"
        headers = self._get_headers("GET", path)
        resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
        resp.raise_for_status()
        data = resp.json()
        return data.get("result", []) if isinstance(data, dict) else (data or [])

    async def get_fills(self, page_size: int = 50) -> list:
        """Fetch recent trade fills (executions)."""
        path = f"/v2/fills?page_size={page_size}"
        headers = self._get_headers("GET", path)
        resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
        resp.raise_for_status()
        data = resp.json()
        return data.get("result", []) if isinstance(data, dict) else (data or [])

    async def get_order_history_range(
        self,
        start_time_us: int,
        end_time_us: int,
        page_size: int = 200,
        max_pages: int = 25,
    ) -> list:
        """Every ORDER in a time window — placed, filled, cancelled alike.

        Fills alone cannot answer "did the follower punch the right order?": an
        order that was placed at the wrong size and then unwound leaves fills
        that net out correctly, and an order the master cancelled without filling
        leaves no fill at all. Both are exactly what the comparison needs to see.

        Same cursor pagination as get_fills_range; get_order_history() takes only
        a page_size and so silently truncates a busy day.
        """
        out: list = []
        after: Optional[str] = None
        for _ in range(max_pages):
            path = (
                f"/v2/orders/history?start_time={int(start_time_us)}"
                f"&end_time={int(end_time_us)}&page_size={page_size}"
            )
            if after:
                path += f"&after={after}"
            try:
                data = await self._get_json(path)
            except Exception as e:
                logger.warning(f"get_order_history_range failed: {e}")
                break
            if data is None:
                break
            rows = data.get("result", []) if isinstance(data, dict) else (data or [])
            out.extend(rows or [])
            meta = data.get("meta") or {} if isinstance(data, dict) else {}
            after = meta.get("after")
            if not after or len(rows or []) < page_size:
                break
        return out

    async def get_fills_range(
        self,
        start_time_us: int,
        end_time_us: int,
        page_size: int = 200,
        max_pages: int = 25,
    ) -> list:
        """Every fill in a time window, following Delta's cursor pagination.

        get_fills() takes only a page_size, so a busy day silently truncates at
        the newest N executions — useless for "did the accounts match over this
        day?", where a missing fill is exactly the thing being looked for. This
        walks `meta.after` until the window is exhausted.

        Bounded by max_pages so a paging bug can't spin forever; the caller is
        told it was truncated by getting exactly page_size * max_pages rows.
        """
        out: list = []
        after: Optional[str] = None
        for _ in range(max_pages):
            path = (
                f"/v2/fills?start_time={int(start_time_us)}&end_time={int(end_time_us)}"
                f"&page_size={page_size}"
            )
            if after:
                path += f"&after={after}"
            try:
                data = await self._get_json(path)
            except Exception as e:
                logger.warning(f"get_fills_range failed: {e}")
                break
            if data is None:
                break
            rows = data.get("result", []) if isinstance(data, dict) else (data or [])
            out.extend(rows or [])
            meta = data.get("meta") or {} if isinstance(data, dict) else {}
            after = meta.get("after")
            # Delta keeps returning the same cursor once the page isn't full, so
            # a short page is the real end-of-window signal.
            if not after or len(rows or []) < page_size:
                break
        return out

    async def get_ticker(self, symbol: str) -> dict:
        """Fetch the public ticker for a symbol (spot_price / mark_price / close).

        Public endpoint (no signature required). Used to source the underlying
        index/spot for computing option notional in the live views.
        """
        path = f"/v2/tickers/{symbol}"
        resp = await self._client.get(f"{self.rest_url}{path}")
        resp.raise_for_status()
        data = resp.json()
        return data.get("result", data) if isinstance(data, dict) else {}

    async def get_wallet_transactions(self, start_time_us: Optional[int] = None, page_size: int = 200) -> list:
        """Fetch wallet ledger transactions (used to sum realized PnL for the day)."""
        q = f"?page_size={page_size}"
        if start_time_us:
            q += f"&start_time={start_time_us}"
        path = f"/v2/wallet/transactions{q}"
        headers = self._get_headers("GET", path)
        resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
        resp.raise_for_status()
        data = resp.json()
        return data.get("result", []) if isinstance(data, dict) else (data or [])

    async def place_order(
        self,
        symbol: str,
        side: str,
        size: int,
        order_type: str = "market_order",
        limit_price: Optional[float] = None,
        reduce_only: bool = False,
        stop_price: Optional[float] = None,
        stop_order_type: Optional[str] = None,
        stop_trigger_method: Optional[str] = None,
        time_in_force: Optional[str] = None,
        client_order_id: Optional[str] = None,
    ) -> dict:
        """Place a market/limit order, optionally a stop (triggered) order.

        reduce_only=True can only reduce/close an existing position (never flips).
        Pass stop_price (+ optional stop_order_type/stop_trigger_method) to place
        a stop / take-profit / bracket-style triggered order.
        time_in_force: Delta accepts only 'ioc' or 'gtc' ('fok' is rejected with
        a bad_schema error). Leave unset for a plain market order.
        """
        path = "/v2/orders"
        body_dict: dict = {
            "product_symbol": symbol,
            "side": side,
            "size": size,
            "order_type": order_type,
        }
        if time_in_force:
            body_dict["time_in_force"] = time_in_force
        if client_order_id:
            # Delta: string, max 32 chars, unique across the user's open orders;
            # echoed back on the order (incl. /v2/orders/history).
            body_dict["client_order_id"] = str(client_order_id)[:32]
        if limit_price is not None and order_type == "limit_order":
            body_dict["limit_price"] = str(limit_price)
        if reduce_only:
            body_dict["reduce_only"] = True
        if stop_price is not None:
            body_dict["stop_price"] = str(stop_price)
            body_dict["stop_order_type"] = stop_order_type or "stop_loss_order"
            body_dict["stop_trigger_method"] = stop_trigger_method or "mark_price"

        body = json.dumps(body_dict)
        # Delta rejects a signature older than ~5s. Under load the request can sit
        # between signing and reaching the exchange (13-21s late, observed
        # 2026-07-30), and the order was then dropped as a permanent 4xx even
        # though nothing was wrong with it. Re-sign and resend once — this is a
        # pure timing failure, and an order that never reaches the exchange is the
        # worst outcome for keeping the follower matched to the master.
        for attempt in (0, 1):
            headers = self._get_headers("POST", path, body)
            resp = await self._client.post(
                f"{self.rest_url}{path}", headers=headers, content=body
            )
            if attempt == 0 and resp.status_code == 401 and "expired_signature" in resp.text:
                logger.warning(
                    "Order signature expired in flight (%s %s %s) — re-signing and retrying",
                    symbol, side, size,
                )
                continue
            break
        try:
            resp.raise_for_status()
        except httpx.HTTPStatusError as e:
            # raise_for_status() drops the response body, but Delta puts the REAL
            # reason there (error.code, e.g. insufficient_margin / order rejected),
            # and without it the engine can only guess "no liquidity". Pull the
            # code out and fold it into the message, while KEEPING e.response so
            # callers that read e.response.text still work.
            detail = ""
            try:
                err = (resp.json() or {}).get("error") or {}
                if isinstance(err, dict):
                    detail = str(err.get("code") or "").strip()
                    ctx = err.get("context")
                    if ctx:
                        detail = f"{detail} ({ctx})" if detail else str(ctx)
                elif err:
                    detail = str(err)
            except Exception:
                detail = ""
            if not detail:
                detail = (resp.text or "")[:200]
            raise httpx.HTTPStatusError(
                f"{e.response.status_code} {detail}".strip(),
                request=e.request, response=e.response,
            ) from None
        return resp.json()

    async def cancel_order(self, order_id: str, product_id: Optional[int] = None) -> dict:
        """Cancel an order. Delta India expects DELETE /v2/orders with a JSON
        body {id, product_id} — the path form /v2/orders/{id} 404s."""
        path = "/v2/orders"
        body_dict: dict = {"id": int(order_id)}
        if product_id is not None:
            body_dict["product_id"] = int(product_id)
        body = json.dumps(body_dict)
        headers = self._get_headers("DELETE", path, body)
        resp = await self._client.request(
            "DELETE", f"{self.rest_url}{path}", headers=headers, content=body
        )
        resp.raise_for_status()
        return resp.json()

    async def edit_order(
        self,
        order_id: str,
        product_id: int,
        stop_price: Optional[float] = None,
        limit_price: Optional[float] = None,
        stop_trigger_method: Optional[str] = None,
        size: Optional[int] = None,
    ) -> dict:
        """Edit an existing order's price, trigger method and/or SIZE
        (PUT /v2/orders). Used to mirror modifications in place.

        `size` was missing, so a master who changed the QUANTITY of a resting
        order had the price mirrored and the quantity silently left alone — the
        follower went on resting its original size. Delta accepts `size` on this
        endpoint; it simply was never sent.
        """
        path = "/v2/orders"
        body_dict: dict = {"id": int(order_id), "product_id": int(product_id)}
        if stop_price is not None:
            body_dict["stop_price"] = str(stop_price)
        if limit_price is not None:
            body_dict["limit_price"] = str(limit_price)
        if stop_trigger_method:
            body_dict["stop_trigger_method"] = stop_trigger_method
        if size is not None:
            body_dict["size"] = int(size)
        body = json.dumps(body_dict)
        headers = self._get_headers("PUT", path, body)
        resp = await self._client.put(f"{self.rest_url}{path}", headers=headers, content=body)
        resp.raise_for_status()
        return resp.json()

    async def place_bracket(
        self,
        product_id: int,
        stop_loss: Optional[dict] = None,
        take_profit: Optional[dict] = None,
        trigger_method: str = "mark_price",
    ) -> dict:
        """Attach a bracket (stop-loss / take-profit) to an existing position via
        Delta's bracket endpoint. trigger_method is the reference price the stop
        prices are evaluated against (mark_price / spot_price / last_traded_price)
        and MUST match the original order — using the wrong one makes an
        index-priced stop look already-triggered ('immediate execution')."""
        path = "/v2/orders/bracket"
        body_dict: dict = {
            "product_id": int(product_id),
            "bracket_stop_trigger_method": trigger_method,
        }
        if stop_loss:
            body_dict["stop_loss_order"] = stop_loss
        if take_profit:
            body_dict["take_profit_order"] = take_profit
        body = json.dumps(body_dict)
        headers = self._get_headers("POST", path, body)
        resp = await self._client.post(f"{self.rest_url}{path}", headers=headers, content=body)
        resp.raise_for_status()
        return resp.json()

    async def edit_bracket_order(
        self,
        order_id: str,
        sl_price: Optional[float] = None,
        tp_price: Optional[float] = None,
    ) -> dict:
        """Modify the stop-loss / take-profit of a bracket order."""
        path = f"/v2/orders/{order_id}/bracket"
        body_dict: dict = {}
        if sl_price is not None:
            body_dict["stop_loss_price"] = str(sl_price)
        if tp_price is not None:
            body_dict["take_profit_price"] = str(tp_price)

        body = json.dumps(body_dict)
        headers = self._get_headers("PUT", path, body)
        resp = await self._client.put(
            f"{self.rest_url}{path}", headers=headers, content=body
        )
        resp.raise_for_status()
        return resp.json()

    async def get_order(self, order_id: str) -> dict:
        """Fetch a single order by ID."""
        path = f"/v2/orders/{order_id}"
        headers = self._get_headers("GET", path)
        resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
        resp.raise_for_status()
        return resp.json()

    async def get_open_orders(self, state: str = "open") -> list:
        """Fetch ALL active orders in the given state ('open' or 'pending').

        Delta's default page size is only 10, so an account with more resting
        orders was silently truncated — orders past the first page were invisible
        to mirroring / cancelling / the dashboard. Page through with the `after`
        cursor (100/page) so we always get the complete set.
        """
        import urllib.parse

        all_orders: list = []
        after: Optional[str] = None
        for _ in range(50):  # safety cap: 50 pages × 100 = 5000 orders
            path = f"/v2/orders?state={state}&page_size=100"
            if after:
                path += f"&after={urllib.parse.quote(after, safe='')}"
            headers = self._get_headers("GET", path)
            resp = await self._client.get(f"{self.rest_url}{path}", headers=headers)
            resp.raise_for_status()
            data = resp.json()
            result = data.get("result", []) or []
            all_orders.extend(result)
            after = (data.get("meta") or {}).get("after")
            if not after or not result:
                break
        return all_orders

    # ------------------------------------------------------------------
    # WebSocket
    # ------------------------------------------------------------------

    async def connect_websocket(
        self,
        on_fill_callback: OnFillCallback,
        on_position_callback: OnPositionCallback,
    ) -> None:
        """Start the WebSocket loop in the background."""
        self._on_fill = on_fill_callback
        self._on_position = on_position_callback
        self._running = True
        self._ws_task = asyncio.create_task(self._ws_loop(), name=f"ws-{self.api_key[:8]}")
        self._worker_task = asyncio.create_task(self._ws_worker(), name=f"wsw-{self.api_key[:8]}")

    @staticmethod
    def _is_fill_event(data: dict) -> bool:
        if data.get("type") != "orders":
            return False
        o = data.get("order", data)
        return o.get("reason") == "fill" or (o.get("state") or "").lower() == "filled"

    async def _ws_worker(self) -> None:
        """Process queued WS messages, FILLS first (so trades copy without waiting
        behind the master's resting-order churn)."""
        while self._running:
            try:
                try:
                    data = self._fill_q.get_nowait()
                except asyncio.QueueEmpty:
                    try:
                        data = await asyncio.wait_for(self._other_q.get(), timeout=0.5)
                    except asyncio.TimeoutError:
                        continue
                await self._handle_ws_message(data)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("WS worker error: %s", exc, exc_info=True)

    async def _ws_loop(self) -> None:
        """Main WebSocket reconnection loop."""
        retry_delay = 5
        while self._running:
            try:
                ws_endpoint = self.ws_url
                logger.info("Connecting to Delta WS: %s", ws_endpoint)

                async with websockets.connect(
                    ws_endpoint,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    self._ws = ws
                    retry_delay = 5  # reset on successful connect

                    # Authenticate
                    await self._ws_authenticate(ws)

                    # Subscribe to orders + positions
                    await ws.send(
                        json.dumps(
                            {
                                "type": "subscribe",
                                "payload": {
                                    "channels": [
                                        {"name": "orders", "symbols": ["all"]},
                                        {"name": "positions", "symbols": ["all"]},
                                    ]
                                },
                            }
                        )
                    )
                    logger.info("WS subscribed to orders + positions for key %s", self.api_key[:8])

                    async for raw_message in ws:
                        # Drain the socket INSTANTLY — never block the reader on
                        # downstream work. Fills go to the priority queue; the
                        # order-churn queue is capped (drop oldest) to bound memory.
                        try:
                            data = json.loads(raw_message)
                        except json.JSONDecodeError:
                            logger.warning("WS received non-JSON message: %s", raw_message[:200])
                            continue
                        if self._is_fill_event(data):
                            self._fill_q.put_nowait(data)
                        else:
                            if self._other_q.qsize() >= self._OTHER_Q_MAX:
                                try:
                                    self._other_q.get_nowait()  # drop oldest churn
                                except asyncio.QueueEmpty:
                                    pass
                            self._other_q.put_nowait(data)

            except (ConnectionClosedOK, ConnectionClosedError) as exc:
                if not self._running:
                    break
                logger.warning("WS closed (%s). Reconnecting in %ds...", exc, retry_delay)
            except Exception as exc:
                if not self._running:
                    break
                logger.error("WS error: %s. Reconnecting in %ds...", exc, retry_delay)

            if self._running:
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 60)  # exponential back-off up to 60 s

        logger.info("WS loop exited for key %s", self.api_key[:8])

    async def _ws_authenticate(self, ws: websockets.WebSocketClientProtocol) -> None:
        """Send key-auth frame and wait for confirmation."""
        timestamp = str(int(time.time()))
        sig_msg = "GET" + timestamp + "/live"
        sig = hmac.new(
            self.api_secret.encode(), sig_msg.encode(), hashlib.sha256
        ).hexdigest()

        await ws.send(
            json.dumps(
                {
                    "type": "key-auth",
                    "payload": {
                        "api-key": self.api_key,
                        "signature": sig,
                        "timestamp": timestamp,
                    },
                }
            )
        )
        # Read the auth response (first message after connect)
        try:
            auth_resp = await asyncio.wait_for(ws.recv(), timeout=10)
            logger.info("WS auth response for %s: %s", self.api_key[:8], auth_resp[:200])
        except asyncio.TimeoutError:
            raise RuntimeError("WS auth response timed out")

    async def _handle_ws_message(self, data: dict) -> None:
        """Route incoming WS messages to registered callbacks."""
        msg_type = data.get("type")

        if msg_type == "orders":
            order = data.get("order", data)
            # Measure how stale this event is by the time we process it: compares
            # Delta's own event timestamp (µs) to now. A high value means the WS
            # read loop is backed up (heavy order flood) or Delta delivered late.
            ts = data.get("timestamp") or order.get("timestamp")
            if ts:
                try:
                    lag = time.time() - float(ts) / 1_000_000.0
                    if lag > 1.0:
                        logger.warning(f"[WSLAG] orders event {lag:.2f}s stale at processing ({order.get('product_symbol')} {order.get('state')}/{order.get('reason')})")
                except Exception:
                    pass
            # Forward every order lifecycle event (create/fill/cancel); the
            # listener decides how to handle each.
            if self._on_fill:
                await self._on_fill(order)

        elif msg_type == "positions":
            position = data.get("position", data)
            if self._on_position:
                await self._on_position(position)

        elif msg_type in ("subscriptions", "info"):
            logger.debug("WS system message: %s", data)

        elif msg_type == "error":
            logger.error("WS server error: %s", data)

    async def disconnect_websocket(self) -> None:
        """Cancel the WS loop task and close the socket."""
        self._running = False
        for _task in (self._ws_task, self._worker_task):
            if _task and not _task.done():
                _task.cancel()
                try:
                    await _task
                except asyncio.CancelledError:
                    pass
        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
        self._ws = None

    async def close(self) -> None:
        """Cleanly shut down the client."""
        await self.disconnect_websocket()
        await self._client.aclose()

    @property
    def ws_connected(self) -> bool:
        return (
            self._ws is not None
            and not self._ws.closed
            and self._ws_task is not None
            and not self._ws_task.done()
        )
