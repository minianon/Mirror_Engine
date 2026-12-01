-- 009_cashflow_today.sql
--
-- Show what the trading made BEFORE fees, beside what it made after.
--
-- realized_pnl_today (007) is the NET figure: the wallet ledger's cashflow,
-- settlement, commission, funding and pnl entries summed together since IST
-- midnight. Commission is negative, so the number on the screen already has
-- the day's fees taken out of it — correctly, but invisibly.
--
-- On 2026-12-01 that mattered enough to ask about. JD algo4 had booked
-- +213.06 of cashflow and paid -41.20 in commission across 34 closes; the
-- dashboard showed +171.86 and nothing said that a fifth of the day's gains
-- had gone to fees. JD algo3 was the same shape: +218.18 against -41.11.
--
-- The sync already reads every one of those ledger entries to produce the net
-- figure; it just discarded the breakdown. Storing the cashflow half means the
-- screen can show gross and net side by side, and the difference between them
-- IS the day's cost of trading — no second exchange call, no deriving one
-- number by subtracting two readings taken at different moments.
--
-- Deliberately only the `cashflow` type, not "everything except commission":
-- settlement and funding are real P&L but are not trading gains, and folding
-- them into a column labelled cashflow would make the subtraction lie.

alter table public.accounts
  add column if not exists cashflow_today numeric not null default 0;

comment on column public.accounts.cashflow_today is
  'Gross trading P&L booked today from CLOSES only — the wallet ledger''s '
  '"cashflow" entries since IST midnight, before commission, funding or '
  'settlement. Written by the same sync pass as realized_pnl_today, so '
  'cashflow_today minus realized_pnl_today is the day''s fees and funding.';
