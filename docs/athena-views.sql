-- Athena views over fidelity_lake (Phase 5, optional).
-- Run each CREATE statement in the Athena query editor, workgroup "fidelity",
-- signed in as exerciseuser (a Lake Formation admin).
--
-- Athena views run with the permissions of the person querying them, so
-- none of these views select account_number. That keeps them usable by
-- FidelityLakeReader, which can't see that column.

-- 1. End-of-day value per account (last snapshot of each UTC day)
CREATE OR REPLACE VIEW fidelity_lake.v_daily_account_value AS
WITH last_snap AS (
  SELECT dt, account_id, max(snapshot_time) AS snapshot_time
  FROM fidelity_lake.holdings
  GROUP BY dt, account_id
)
SELECT h.dt,
       h.account_id,
       h.account_name,
       h.snapshot_time,
       round(sum(h.market_value), 2)                    AS market_value,
       round(sum(h.units * h.cost_basis), 2)            AS cost,
       round(sum(h.market_value - h.units * h.cost_basis), 2) AS unrealized_pnl,
       count(*)                                          AS positions
FROM fidelity_lake.holdings h
JOIN last_snap l
  ON h.dt = l.dt AND h.account_id = l.account_id AND h.snapshot_time = l.snapshot_time
GROUP BY h.dt, h.account_id, h.account_name, h.snapshot_time;

-- 2. End-of-day gain/loss per position (cost_basis is per share)
CREATE OR REPLACE VIEW fidelity_lake.v_position_pnl AS
WITH last_snap AS (
  SELECT dt, account_id, max(snapshot_time) AS snapshot_time
  FROM fidelity_lake.holdings
  GROUP BY dt, account_id
)
SELECT h.dt,
       h.account_name,
       h.symbol,
       h.kind,
       h.units,
       h.price,
       h.cost_basis,
       round(h.market_value, 2)                                   AS market_value,
       round(h.market_value - h.units * h.cost_basis, 2)          AS unrealized_pnl,
       round(100 * (h.price - h.cost_basis) / nullif(h.cost_basis, 0), 2) AS pnl_pct
FROM fidelity_lake.holdings h
JOIN last_snap l
  ON h.dt = l.dt AND h.account_id = l.account_id AND h.snapshot_time = l.snapshot_time;

-- 3. Daily price summary per symbol from the Alpaca trades
CREATE OR REPLACE VIEW fidelity_lake.v_daily_ticks AS
SELECT dt,
       symbol,
       min_by(price, "timestamp") AS open,
       max(price)                 AS high,
       min(price)                 AS low,
       max_by(price, "timestamp") AS close,
       sum(size)                  AS volume,
       count(*)                   AS trades
FROM fidelity_lake.market_ticks
GROUP BY dt, symbol;

-- 4. Total portfolio value over time, every 15-minute ValuePortfolio run
CREATE OR REPLACE VIEW fidelity_lake.v_portfolio_value_intraday AS
SELECT dt,
       valued_at,
       round(sum(value), 2)                                  AS total_value,
       sum(CASE WHEN source = 'alpaca' THEN 1 ELSE 0 END)    AS live_prices,
       sum(CASE WHEN source = 'fidelity' THEN 1 ELSE 0 END)  AS fallback_prices
FROM fidelity_lake.portfolio_valuations
GROUP BY dt, valued_at;
