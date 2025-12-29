CREATE OR REPLACE TABLE crypto_analytics.daily_market
PARTITION BY price_date AS
SELECT
  price_date,
  COUNT(*) AS total_coins,
  SUM(market_cap) AS total_market_cap,
  AVG(current_price) AS avg_price
FROM crypto_analytics.stg_crypto
GROUP BY price_date;
