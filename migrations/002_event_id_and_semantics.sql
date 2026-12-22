-- Idempotency key, honest column names/types.
--   * price_usd  -> price        (the pair is BTCUSDT, so the unit is USDT)
--   * recorded_at BIGINT epoch-ms -> TIMESTAMPTZ (time the price was fetched)
--   * currency ('Bitcoin', constant) -> symbol ('BTCUSDT')
--   * event_id UNIQUE: lets the consumer INSERT ... ON CONFLICT DO NOTHING.
-- No rows are deleted. Rows that earlier consumer restarts duplicated keep a
-- 'legacy-dup:<id>' event_id so they stay visible and can be reviewed.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM crypto_prices WHERE currency IS DISTINCT FROM 'Bitcoin') THEN
        RAISE EXCEPTION 'crypto_prices.currency has values other than Bitcoin; refusing to drop it';
    END IF;
END $$;

ALTER TABLE crypto_prices RENAME COLUMN price_usd TO price;
ALTER TABLE crypto_prices ADD COLUMN symbol   TEXT;
ALTER TABLE crypto_prices ADD COLUMN event_id TEXT;

-- The first row per millisecond gets the same id a replayed old-format Kafka
-- message maps to (see consumer/app/events.py), so replays are skipped.
WITH ranked AS (
    SELECT id,
           row_number() OVER (PARTITION BY recorded_at ORDER BY id) AS rn
    FROM crypto_prices
)
UPDATE crypto_prices p
SET symbol   = 'BTCUSDT',
    event_id = CASE WHEN r.rn = 1 AND p.recorded_at IS NOT NULL
                    THEN 'BTCUSDT:legacy:' || p.recorded_at
                    ELSE 'legacy-dup:' || p.id END
FROM ranked r
WHERE r.id = p.id;

ALTER TABLE crypto_prices
    ALTER COLUMN recorded_at TYPE TIMESTAMPTZ USING to_timestamp(recorded_at / 1000.0);
ALTER TABLE crypto_prices DROP COLUMN currency;
ALTER TABLE crypto_prices ALTER COLUMN symbol   SET NOT NULL;
ALTER TABLE crypto_prices ALTER COLUMN event_id SET NOT NULL;
ALTER TABLE crypto_prices ADD CONSTRAINT crypto_prices_event_id_key UNIQUE (event_id);
CREATE INDEX crypto_prices_symbol_recorded_at_idx ON crypto_prices (symbol, recorded_at);
