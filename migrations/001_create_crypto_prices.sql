-- Original schema, unchanged, so databases created by the first version of
-- this project are recognised and upgraded by 002 instead of being recreated.
CREATE TABLE IF NOT EXISTS crypto_prices (
    id          SERIAL PRIMARY KEY,
    currency    VARCHAR(50),
    price_usd   NUMERIC,
    recorded_at BIGINT
);
