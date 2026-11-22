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
  ON h.dt = l.dt AND h.account_id = l.account_id AND h.snapshot_time = l.snapshot_time
