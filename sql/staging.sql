CREATE OR REPLACE TABLE crypto_analytics.stg_crypto AS
SELECT
  id,
  symbol,
  name,
  current_price,
  market_cap,
  DATE(last_updated) AS price_date
FROM crypto_raw.crypto_json;
