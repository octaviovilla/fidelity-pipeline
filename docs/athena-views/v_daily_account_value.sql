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
GROUP BY h.dt, h.account_id, h.account_name, h.snapshot_time
