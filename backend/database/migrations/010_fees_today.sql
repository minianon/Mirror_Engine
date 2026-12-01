-- 010_fees_today.sql
--
-- What the cycle's trading COST, as its own figure.
--
-- 009 added cashflow_today so the screen could show gross beside net, the gap
-- between them being the day's fees. That gap is only the fees when every
-- counted ledger entry is either a close or a fee -- and settlement is
-- neither. On 2026-12-01 the `Tushar` account had +36.28 of realised P&L with
-- nothing closed: the options simply expired and settled. Its cashflow was 0,
-- so `cashflow_today - realized_pnl_today` came to -36.28 and would have been
-- printed as a fee on an account that had paid none.
--
-- Commission and funding are already read in the same ledger pass that
-- produces the other two figures. Storing their sum means the fee column is
-- the fees, on every account, whatever mix of closes and settlement made up
-- the cycle -- and it needs no second exchange call and no subtraction of two
-- readings taken at different moments.
--
-- cashflow_today stays: it is still the honest gross-from-closes figure, and
-- the same pass writes it. It is simply no longer what the screen calls
-- "cashflow" -- that column now sums the per-position premium in/out, which
-- is what cashflow means in the positions table, in Delta's own position
-- payload, and in Option_Scope.

alter table public.accounts
  add column if not exists fees_today numeric not null default 0;

comment on column public.accounts.fees_today is
  'Commission and funding booked this expiry cycle (negative = paid), summed '
  'directly from the wallet ledger by the same pass as realized_pnl_today. '
  'NOT cashflow_today minus realized_pnl_today: that difference misreads an '
  'account whose P&L came from settlement rather than from closes.';
