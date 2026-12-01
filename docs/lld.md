# Mirror Engine — Low-Level Design

Schema, events, state, and the exact rules each path follows. Reflects the code at commit `83ca10d` (1 Dec 2026). For the overall picture see the [HLD](hld.md).

---

## 1. Database (Supabase Postgres)

Base tables in `backend/database/supabase_schema.sql`; changes in `backend/database/migrations/001`–`008`. Every domain row carries `owner_id` (migration 001); Row-Level Security (002) restricts reads to the owner or an admin — the backend uses the service key and bypasses it.

### `accounts`
| Column | Notes |
|---|---|
| `id`, `name`, `owner_id` | |
| `api_key`, `api_secret` | Fernet-encrypted at rest (`enc:v1:` prefix), decrypted inside `DeltaClient` |
| `is_master` | |
| `master_id` | follower → its master (006). `ON DELETE SET NULL`: a follower of a deleted master follows nobody |
| `environment` | `demo` / `live` / `paper` (008). A **paper** row has no API keys and a `balance` you set by hand; `accounts_credentials_unless_paper` requires keys on every other row, and `accounts_paper_is_never_master` refuses `is_master` on a paper one |
| `status` | `active` / `paused` / `error` / `circuit_break` |
| `allocation_mode`, `allocation_value` | `auto_ratio` / `multiplier` / `fixed` / `capital_pct` |
| `allocated_balance` | replaces the real balance in the auto ratio (001) |
| `max_position_size` | hard cap on any follower order |
| `tp_sl_offset` | on a master: how far its followers' SL/TP sit beyond its own (005); default 50 when unset. Multiplied by the follower's **rung** — see §4.5 |
| `balance`, `available_margin`, `used_margin`, `today_pnl`, `realized_pnl_today` (007) | refreshed by the live position poller |
| `consecutive_failures` | executor's circuit-breaker counter |

### `trades` — one row per master order that reached the fill path
`master_trade_id` (unique; the master order id, or `ord:<id>` for an order-stage row, 004), `symbol`, `side`, **`quantity` = how much of that order has been copied so far** (the per-order claim, §4.1), `entry_price`, `trade_type`, `status` (`processing` / `copied` / `partial` / `failed`), `raw_payload`.

### `trade_copies` — one row per (master order, follower) leg
`trade_id`, `account_id`, `follower_order_id`, `quantity` (filled), `requested_quantity` (the proportional target, 003), `master_order_id` (004), `execution_price`, `slippage_*`, `execution_time_ms`, `status` (`pending` / `filled` / `partial` / `failed` / `skipped` / `retrying`), `failure_reason`.

### `paper_orders`, `paper_positions` (008)
A paper account's whole book. `PaperClient` reads and writes these instead of the exchange: orders carry the same shape the engine expects (`state`, `unfilled_size`, `stop_price`, `stop_order_type`, `reduce_only`), positions carry size and entry. State lives in Postgres rather than memory because the backend reloads on every deploy, and a paper book that vanished on reload would be useless for watching a day's copying.

### `positions`, `alerts`, `profiles`, `auth_otps`
`positions` caches live positions for the dashboard (a closed symbol's row is **deleted**, not zeroed). `alerts` holds the in-app feed (`level`, `type`, `message`, `metadata`, `is_resolved`). `profiles(id, email, role)` and `auth_otps` back auth (001).

---

## 2. Events

All pushed by `TradeListener` to Redis and carrying `owner_id` **and `master_account_id`**.

| Queue | Action | Produced when | Consumer |
|---|---|---|---|
| `trade_events` | fill | a master **market** order fills (each piece) — `quantity` is **filled so far** (`size − unfilled_size`) | `process_fill` |
| `order_events` | `place` | a master limit/stop is open/pending (incl. the 30s re-push, `source="reconcile"`) | `_mirror_place` |
| | `cancel` | a master order is cancelled | `_mirror_cancel` |
| | `master_filled` | a master **limit** fills (partial or full) | `_escalate_after_master_fill`, `_confirm_order_copied` |
| | `master_stop_filled` | a master SL/TP fills | `_mark_hands_off` |
| | `reconcile_positions` | every 10s, with the master's positions | `_reconcile_positions` |
| | protection sync | every 30s, the master's resting stops | `_sync_protection` |

Every order event also carries **`master_order_created_at`** — when the master placed it. The 30s sweep runs on its own clock and cannot otherwise tell "the follower never got this" from "the follower is getting it right now"; see §4.2.

The listener marks a master order **filled** (Redis `masterfilled:<id>`, 24h) only when it is **completely** filled — a first partial fill does not.

---

## 3. Dispatch and locking (`main.py`, `core/leg_locks.py`)

* `redis_consumer` / `order_consumer` `BRPOP` and start **one task per event**.
* Each event with a symbol runs inside `leg_locks.hold(master_id, symbol)`. Locks are per **(master, symbol)** — two masters on one strike never block each other.
* **Live events** wait `LIVE_ACQUIRE_TIMEOUT = 30s`, then run anyway (a master trade must not be dropped). **Reconciler** corrections and **confirm-copy** take the same lock; the reconciler waits `ACQUIRE_TIMEOUT = 5s` and skips the leg if busy.
* Locks are not re-entrant; a path that holds one never asks again. Idle locks are evicted after an hour.

---

## 4. Copy paths (`core/copy_engine.py`)

**The mirror path is four functions** (1 Dec 2026): `_mirror_place` prepares the
event and loops followers; `_mirror_place_one` does one follower's copy;
`_mirror_bracket_leg` mirrors a position-attached SL/TP; `_size_entry_leg`
decides how many lots an entry opens. It was one 1,098-line function holding 94
locals, with 8 names exempted from the unbound-local guard; every piece is now
under CPython's 64-local tracking limit and **one** exemption remains across the
whole path. Inside `_mirror_place_one`, `return` means "next follower".


### 4.1 Market fills — `process_fill`
1. **Stale entry guard:** an entry event older than `FRESH_ENTRY_SEC` (180s) is dropped.
2. **Claim** (`_claim_master_fill`): read the `trades` row for the order id. None → insert (`quantity = filled so far`). Exists with `quantity < filled so far` → conditional update `quantity: old → new`; only the winner of a race proceeds, with `copied_before = old`. Otherwise skip (a repeat or a late piece).
3. **Group:** `_split_accounts(master_id=event.master_account_id)` → this master's active followers only.
4. **Classify:** a fill that leaves the master not on the side it would open is reclassified as an exit (an unflagged close).
5. **Size per follower** (all targets use `ceil(master_size × ratio)`, `min_one=False`):
   * **Entry, first claim:** `share(filled so far)`.
   * **Entry, further piece:** `share(filled so far) − share(copied_before)`, capped at `target(master position) − held`.
   * **Exit, in one go** (`copied_before == 0` and the order is complete): `held − target(master remaining)`; skip inside the deadband.
   * **Exit, in pieces** (`copied_before > 0` or `unfilled_size > 0`): `floor_share(filled so far) − floor_share(copied_before)`, capped at `held − target`; if the master is now flat and this is the last piece, `held` (close the remainder). Master size read fresh.
6. **Execute** via `order_executor.execute` (§4.6) and record legs, ledger and status.

### 4.2 Resting orders — `_mirror_place`
* **Idempotency:** `ordermap:<master order>` → `{follower: follower order}`. An existing live mirror is left alone unless the event is an edit; one that **filled** (`mirrordone:<order>:<follower>`) is never re-placed; one the master cancelled (`ocancel:<order>` tombstone) is never resurrected.
* **Stale events** older than `STALE_EVENT_RECHECK_SEC` (3s) are re-checked against the exchange.
* **Settled?** `_master_order_settled`: (1) the `masterfilled` marker → yes; (2) present in a fresh read of the master's resting book → no; (3) ask the exchange: done → yes; **open with a partial fill → no (still rests)**; cancelled → yes if anything filled. The unfilled amount from (3) is remembered for sizing.
* **Entry sizing:** still resting → treat the master's resting entries on the symbol as one ladder: `target(master position + Σ unfilled rungs) − held`, split across rungs by largest remainder (`core/ladder.py`). Already filled → `target(master position) − (held + the follower's resting orders on that side)`, holding read fresh (`_held_plus_resting`).
* **Exit sizing:** filled → `held − target − the follower's resting exits`; resting → coverage of the master's exit ladder; then capped at the follower's uncovered position (`_cap_close_to_room`).
* **Protective orders** route to their own branch, sized to the held position, trigger from `_follower_trigger` (§4.5).
* **Edits** edit the follower's copy (price and size). If the edit fails while the copy is still resting, it is **cancelled first**; if that cancel fails, nothing is re-placed.
* **Placement** through `_place_order_with_retry` with `client_order_id = mo<master order id>_<6 hex>` (§4.7). A copy that came from the 30s re-push *may* mean the live copy never landed → `_announce_sweep_fill` decides. It alerts (Mismatch + Reconciler-corrected) only when the master's order is at least `RECONCILE_ALERT_MIN_AGE_SEC` (10s) old, or when its age cannot be read; younger than that the sweep simply raced the live mirror and the placement is logged instead. **The gap is filled either way** — only the message is gated. 1 Dec 2026: the sweep ran 89ms after the master placed an order and told the desk the live copy had never reached the exchange; it arrived 1.5s later.
* **Followers** are the event's group only (`_split_accounts(master_id=event.master_account_id)`).

### 4.3 Cancels — `_mirror_cancel`
1. Tombstone `ocancel:<order>`.
2. **Master** = `_event_master(event)` (the one the event names; a demoted master → none).
3. A cancelled **stop**: propagate only on `reason=stop_cancel`; a fired stop leaves the follower's alone.
4. **Targets** = the order's `ordermap`; if empty, this master's followers only (`_follows`: `master_id` equal).
5. Per target (skipping any follower of another master): cancel the mapped copy, or **self-heal** with `_find_follower_order` — exact `client_order_id` prefix `mo<order>_`; else (untagged legacy copies) same side **and** exact price, never a copy tagged for another order; no price → nothing.
6. **Settle** (`_settle_exit_after_cancel`, plain orders): unless hands-off, close `held − target(master now) − the follower's resting exits`, at market, reduce-only, outside the deadband. An unreadable book counts as nothing resting.

### 4.4 After a master limit fills
* `_escalate_after_master_fill`: a **partial** master fill keeps the copy queued (no clock). On a full fill each mirror gets `ESCALATE_WAIT_SEC` (5s); the remainder is cancelled and sent at market, sized from the follower's own order, at most once per mirror (`escalating:<order>` claim).
* `_confirm_order_copied` (separate task, after `ORDER_CONFIRM_SETTLE_SEC` = 3s): once per (order, follower) (`confirmed:` marker), defer while the mirror still rests; otherwise, **inside the leg lock with a fresh read**, buy `min(order share − legs filled, position target − held)`. With nothing mirrored it checks this master's followers only.

### 4.5 Stops — `_follower_trigger`
`trigger = master ± (rung + 1) × offset`, where offset = master's `tp_sl_offset` or 50, **rung** is the follower's index among that master's active followers (oldest first, from `_tp_sl_params`), and the sign moves **away from the current price**: `+` if the master's trigger is above it, `−` if below. So follower 1 sits one offset out and follower 2 two — before 26 Nov the rung was fetched and thrown away, putting both of Dhwani's followers on 64,050 behind a master at 64,000, which is the pack of identical stops the offset exists to break up. The rung is returned even when the master has set no offset: the offset and the rung are two different facts, and collapsing them gave every follower rung 0 on exactly the desks nobody had tuned. The current price comes from the contract's public ticker field for the order's trigger method (`spot_price` / `mark_price` / `close`). Unreadable price, or a result ≤ 0 → the master's own trigger. Used by bracket mirrors (incl. edits), protective mirrors and `_sync_protection`.

When the master's stop fires: `master_stop_filled` → `handsoff:<owner>:<follower>:<symbol>` (24h). The reconciler and the post-cancel settle leave that leg alone; the orphan alert is suppressed. Cleared when the follower is flat or the master re-enters.

### 4.6 Executing a market copy — `order_executor.execute`
Rest a limit at the master's price for up to `FILL_WAIT_SEC` (5s, polling every 0.25s), then market the remainder; record the leg (`trade_copies`), slippage and latency. Consecutive failures feed the account's circuit breaker; success resets it.

### 4.7 Placing with retry — `_place_order_with_retry`
Every order carries a `client_order_id` (`mo<order>_<hex>` for mirrors, `me<28 hex>` otherwise; Delta: string ≤ 32 chars, unique across open orders). A 4xx other than 429 is raised. On a timeout / 5xx / 429, wait 5s, then look for the id in the follower's open orders and recent history — **found means the first attempt landed** and it is returned instead of placing again.

---

## 5. Reconciler — `_reconcile_positions` (every 10s per master)

**Three functions since 27 Nov 2026**, same behaviour: `_reconcile_positions` gathers the pass and loops followers, then calls `_reconcile_follower_holdings` (legs the follower holds — trim, close, cover, hold) and `_reconcile_master_holdings` (legs the master holds — open, top up). It was one 871-line function with 91 locals; CPython only flow-tracks the first 64, past which it reports plainly-bound names as possibly-unbound and `test_reconcile_unbound`'s guard goes blind to the real thing. The split took it to 268 / 55 / **zero** flagged names. The bodies moved unchanged, one indent shallower.

For each follower of the event's master (`fpos` read strictly; a failed read skips the follower):

| Follower vs target | Action | Extra conditions |
|---|---|---|
| holds, master flat | **close** | not hands-off; manual master exit, or `STALE_ORPHAN_SEC` (60s) past the master's exit |
| opposite side | **close** | |
| right side, too big | **trim** | not while the master is working an order on the leg |
| right side, too small | **top up** | not below the master's peak (`mpeak`); `TRIM_SETTLE_SEC` (10s) since the master's last fill |
| flat, master holds | **open** | master's last **opening** fill on the leg ≤ `FRESH_ENTRY_SEC` (180s), else ℹ️ Left out of sync |

Every action: seen on **two consecutive passes**; outside the deadband `max(1 lot, RECON_SIZE_TOLERANCE_PCT = 5%)`; inside the leg lock; **last look** (`_live_signed_fresh` + `_still_worth_acting`, or the inline equivalent for open) so it sends the smaller of what it planned and what is still true. Each leg is isolated: one leg's exception costs that leg only and raises 🔥 Engine error. A discrepancy still present after `STUCK_AFTER_SEC` (60s) raises ⏳ Not corrected.

Two reads the reconciler and the copy paths both depend on, each fixed after it changed a number rather than a log line:

* **The follower's resting book is deduped by order id.** Delta returns the same order under *both* `state=open` and `state=pending`, so `_follower_resting_cover` and `_resting_same_side` counted every resting order twice. 27 Nov, JD algo3 on P-BTC-58000: the master was working two exit rungs of 2750, the follower had one 2749 copy resting, and 2749 counted as 5498 against a 5498 position — fully covered, so the second rung was refused every 30 seconds for hours. The same overlap was already handled in `_master_exit_rungs`, the protection sweep, the listener and the positions API; it was missed in the two places that turn the listing into a *number*. Both still read both pages — dropping one would lose the stops that only appear under `pending`.
* **A master who reads FLAT right after his own fill may be lagging.** `_master_flat_or_lagging` keeps asking while the answer is exactly zero — three attempts, 250ms apart, at most half a second — before accepting it. One fresh read was not enough: on 30 Nov Delta's position endpoint was 70ms behind the fill, so a 3300-lot *entry* was routed down the close path, found nothing to reduce, and copied nothing until confirm-copy swept five seconds later. Both ways of being wrong are expensive (a close read as an entry strands the follower in a position the master has left), so this buys evidence rather than changing the default. `None` means "could not tell" and is never retried into a zero.

`_sync_protection` (every 30s): places a follower SL/TP the master has and the follower lacks (after two sweeps), cancels one the master dropped. Delta refusing a bracket with `no_open_position` means the leg went flat between the sweep deciding and the bracket landing — logged, not alerted, and not a "Mirror Failed".

---

## 6. Redis keys (beyond the queues)

| Key | Holds | TTL |
|---|---|---|
| `ordermap:<master order>` | `{follower: follower order}` | 7d |
| `ordersize:<master order>` | master size each mirror reflects (resize detection) | 7d |
| `mirrordone:<order>:<follower>` | this mirror filled — never re-place | 7d |
| `ocancel:<order>` | the master cancelled it — never resurrect | 10 min |
| `masterfilled:<order>` | master order completely filled | 24h |
| `escalating:<…>`, `confirmed:<order>:<follower>` | once-only claims | 7d |
| `oledger:<order>`, `oledger:sym:<owner>:<symbol>` | per-order ledger: master order + each follower's outcome | 7d |
| `handsoff:<owner>:<follower>:<symbol>` (+ index) | leave this leg to the follower's own stop | 24h |
| `mpeak:<master>:<symbol>` | master high-water mark (unwind detection) | — |
| alert keys (`recon:`, `drift:`, `stale:`, `orphan:`, …) | once-per-episode alert suppression | episode / window |

---

## 7. Alerts (`services/telegram_client.py`)

| Function | Message |
|---|---|
| `notify_mismatch` | ⚠️ Mismatch (stage one, at the second sighting) |
| `notify_correction` | 🔧 Reconciler corrected |
| `notify_holding` | ⏸ Holding on purpose |
| `notify_stuck` | ⏳ Not corrected |
| `notify_fail` | ⚠️ Mirror Failed / 🔥 Engine error / 🛑 Stopped retrying / ℹ️ Left out of sync (deliberate skips) |
| `send_alert` | forwarded feed alerts: high slippage, no liquidity |

`position_mismatch` rows are in-app only (`SILENT_ALERT_TYPES`) — the Alert Feed page is the only place they surface, which is why that page stayed in the nav when Trades Log and Comparison left it.

**The paper gate** is the first thing `send_message` does, so it covers every `notify_*` including ones added later. It reads `_paper_names` / `_paper_ids`, filled by `_refresh_accounts()` — its own function since 27 Nov, called by both the gate and the routing lookup. Before that the sets were filled only as a side effect of routing, which runs *after* the gate, so a cold cache let one paper alert into the group per restart and per newly created or renamed paper account; and because the routing lookup returns early when `TELEGRAM_CHAT_ROUTES` is unset, the sets would never have filled at all without it. The failure direction is deliberate: an unreadable database leaves the caches as they were and the alert is **sent**, because paper noise in the group is cheap and a real alert swallowed is a position nobody hears about.

Routing: `TELEGRAM_CHAT_ROUTES` by owner, else `TELEGRAM_CHAT_ID`. A chat upgraded to a supergroup is followed automatically (`migrate_to_chat_id`), but update the `.env` too. `notify_open` / `notify_close` exist and are deliberately never called.

---

## 8. Timers and limits

| Name | Value | Where |
|---|---|---|
| Position reconcile | 10s | `POSITION_RECONCILE_SEC` |
| Order sweep / protection sync | 30s | `RECONCILE_INTERVAL_SEC` |
| Limit copy fill window after the master's fill | 5s | `ESCALATE_WAIT_SEC` |
| Executor limit-before-market | 5s | `FILL_WAIT_SEC` |
| Confirm-copy settle | 3s | `ORDER_CONFIRM_SETTLE_SEC` |
| Stale event re-check | 3s | `STALE_EVENT_RECHECK_SEC` |
| Late-entry cut-off | 180s | `FRESH_ENTRY_SEC` |
| Settle before resizing | 10s | `TRIM_SETTLE_SEC` |
| Orphan after the master left | 60s | `STALE_ORPHAN_SEC` |
| Mismatch alert after | 8s | `MISMATCH_ALERT_AFTER_SEC` |
| Not-corrected alert after | 60s | `STUCK_AFTER_SEC` |
| Deadband | 5% / 1 lot | `RECON_SIZE_TOLERANCE_PCT` |
| Leg lock wait — live / reconciler | 30s / 5s | `LIVE_ACQUIRE_TIMEOUT` / `ACQUIRE_TIMEOUT` |
| Follower SL/TP offset | 50 × (rung + 1) | `DEFAULT_TP_SL_OFFSET`, per master `tp_sl_offset` |
| Live mirror's grace before the sweep may call it failed | 10s | `RECONCILE_ALERT_MIN_AGE_SEC` |
| Flat re-check after a master fill | 3 × 250ms | `_FLAT_RECHECK_ATTEMPTS`, `_FLAT_RECHECK_PAUSE` |
| Dashboard position-view cache | 2s | `api/positions._POS_TTL` |
| Slippage alert | > 2% and ≥ $5 | `SLIPPAGE_ALERT_PCT`, `SLIPPAGE_ALERT_MIN_USD` |
| Masters per owner / followers per master | 5 / 2 | `api/accounts.py` |

---

## 9. Paper accounts (`services/paper_client.py`, `services/client_factory.py`)

`client_for(account)` is the **one** place that decides real or paper; `test_paper_wiring.py` pins that only four files may name `DeltaClient`. Everything downstream — engine, reconciler, position monitor, report, alerting — is unaware.

`PaperClient` carries `DeltaClient`'s whole method surface **and its exact signatures**. That is not a style choice: the engine calls both through one line and names every argument, and a `place_bracket` written with an invented shape meant every paper bracket died on `missing 1 required positional argument: 'symbol'` for a whole session, leaving two accounts holding positions with no stop at all. `test_paper_contract.py` now binds every engine call against both clients and reads the method list out of `copy_engine.py` so it cannot rot.

Three rules it holds itself to:

1. **Never block.** A paper follower sits in the same follower loop under the same leg lock as the real ones. Every call is local except the public ticker and a one-product symbol lookup, both bounded by `MARK_TIMEOUT_SEC` (2s) — well under `LIVE_ACQUIRE_TIMEOUT`.
2. **Never be a master.** Refused in `__init__`, in the model and in the database. A fake master would move real money on invented trades.
3. **The balance is whatever the row says.** Fixed on purpose: a drifting paper balance would make a copy bug and ratio drift look identical.

What it simulates, honestly: market orders fill in full at the mark; limit orders rest and fill when the mark reaches them (2s tick); stops and take-profits rest as `pending` and become market orders when their **trigger reference** is crossed; `reduce_only` is clamped to the position and can never flip it. Fees, funding and liquidation do not exist — read a paper account's P&L as fiction.

**Two prices, two jobs.** On an option, `mark_price` is the premium (~38) and `spot_price` is BTC (~60,500). A stop's trigger is a BTC level, so `_trigger_px` evaluates it against the reference its `stop_trigger_method` names, while `_mark` prices the **fill**. Collapsing the two into one float fired every resting stop the instant it was placed and closed both paper books in a second. A stop whose reference cannot be read **waits**. `get_ticker` returns the ticker unwrapped, the way `DeltaClient` does, because the engine reads the field straight off it — wrapped, `_trigger_reference` read `None` and placed follower stops *at* the master's price instead of a rung beyond.

Order ids start above 9e9 so they cannot collide with Delta's sequence.

---

## 10. Report truthfulness (`core/order_compare.py`, `core/daily_report.py`)

The report is the only routine message the desk gets, so a false finding costs more than a missing one. Each rule below exists because the report accused the engine of something it had not done.

| Rule | Why |
|---|---|
| Grade against `trade_copies.requested_quantity` | what the engine ASKED FOR. Re-deriving from today's balance ratio measures the ratio's drift — thirteen false findings in one day |
| …and move it when the master **resizes** | the number was written once at placement. A master editing 1000 → 1 left two perfect 1-lot copies graded against 981 and 867. Recorded at edit time, not absorbed by a tolerance: any tolerance wide enough for that hides the double-sizing bug the report exists to catch |
| Sum the **pieces** of one master order | a market fill arriving in pieces is several follower orders; comparing one piece's order against another's target read as a 6.3× over-punch |
| Group ladder rungs by a **60s window** | a ladder is one decision. Day-wide grouping merged unrelated trades |
| `settled` — an expiry settlement is not a copy | Delta closes expired contracts on both books at 12:00 UTC; the report paired them and graded the sizes |
| `not_yet` — an order placed before the follower existed | a follower added today is not to blame for this morning |
| `skipped` rungs are not charged to the follower | a ladder charges a follower only for the rungs it owed |
| A derived target gets a 1% tolerance | it is an estimate, and the note says so: "an estimated target of ~N (none on record)" |
| **No rate at all** when nothing was graded | a day whose every leg settled reported "100% match". `match_rate_pct` is `None`, rendered as "nothing to grade" in neutral tone |
| **One report per master** | grading two desks on one login together compared one's followers against the other's orders — 32 findings, 60% headline, all false, while the books matched perfectly |

`fill_compare.master_groups(accounts)` splits accounts by the master each follower names. A follower naming none joins the only master there is; with two or more it comes back as **unassigned** and is reported rather than guessed at.

---

## 11. Tests (`backend/tests/`)

Self-contained scripts, **69 files**; `python backend/tests/run_all.py` runs them all. The in-memory exchange (`test_end_to_end.py`) holds positions and an order book, fills market orders, rests limits and applies reduce-only rules. Files most relevant to the rules above:

| File | Covers |
|---|---|
| `test_end_to_end.py` | a full session: open, mirror, edit, cancel, stale re-mirror, top-up, trim, hands-off, two masters on one owner |
| `test_split_fill.py` | market orders filling in pieces — entries and exits, overlapping, slow, repeated, out of order |
| `test_cancel_cross_group.py` | one master's cancel / confirm-copy never acts on another group; demoted and masterless cases |
| `test_concurrency_guards.py` | live leg wait, open last look, failed edit, lost-response retry, settle with resting exits, two master orders seconds apart, confirm-copy lock |
| `test_partial_and_selfheal.py` | a part-filled master order still rests; self-heal cancels only the exact copy; mirror ids |
| `test_stop_after_master.py` | follower SL/TP beyond the master's |
| `test_settled_race.py`, `test_confirm_copy.py`, `test_escalation_race.py` | the settled check, confirm-copy, one escalation per mirror |
| `test_reconcile_unbound.py`, `test_last_look.py`, `test_leg_locks.py` | reconciler robustness, last look, lock keying |
| `test_fill_compare.py`, `test_order_history.py`, `test_pending_legs.py` | comparison report and copy history |
| `test_report_truthfulness.py`, `test_master_resize_target.py`, `test_report_master_groups.py` | every rule in §10 — each pins the false finding it removed *and* that the real finding still fires |
| `test_paper_client.py`, `test_paper_contract.py`, `test_paper_wiring.py` | the paper account behaves like an account, answers the engine's exact calls, and is constructed in only one place |
| `test_stop_ladder.py`, `test_resting_double_count.py`, `test_flat_read_race.py`, `test_peak_readback.py`, `test_sweep_race_alert.py` | the rung per follower, the open/pending double count, the lagging flat read, the peak round trip, the sweep's 89ms race |
| `test_positions_view_cache.py` | the dashboard's cache is shared, short, and never reaches anything that sizes an order |

**Two habits worth keeping.** Several of these were written, passed, and were then found to pass *with the fix reverted* — they tested a helper nobody called. Every fix here is now verified by putting the bug back and watching the suite go red. And where a test asserts a property of the code's shape rather than its behaviour, it reads the source of **all** the functions that make up the path, not one of them — splitting `_reconcile_positions` broke five such tests that were looking in the only place the code used to be.
