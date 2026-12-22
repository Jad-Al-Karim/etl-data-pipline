-- Defence in depth: the consumer already validates every message, this makes the
-- database refuse an invalid new row too. NOT VALID = existing rows (which may
-- legitimately contain NULLs from the first version) are neither scanned nor
-- rejected, so this migration cannot fail on, or alter, existing data.
ALTER TABLE crypto_prices
    ADD CONSTRAINT crypto_prices_price_positive
    CHECK (price IS NOT NULL AND price > 0 AND recorded_at IS NOT NULL) NOT VALID;
