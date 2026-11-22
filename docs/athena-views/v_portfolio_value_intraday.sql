CREATE OR REPLACE VIEW fidelity_lake.v_portfolio_value_intraday AS
SELECT dt,
       valued_at,
       round(sum(value), 2)                                  AS total_value,
       sum(CASE WHEN source = 'alpaca' THEN 1 ELSE 0 END)    AS live_prices,
       sum(CASE WHEN source = 'fidelity' THEN 1 ELSE 0 END)  AS fallback_prices
FROM fidelity_lake.portfolio_valuations
GROUP BY dt, valued_at
