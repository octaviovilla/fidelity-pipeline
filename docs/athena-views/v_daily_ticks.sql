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
GROUP BY dt, symbol
