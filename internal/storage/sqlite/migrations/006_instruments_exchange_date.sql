CREATE INDEX IF NOT EXISTS idx_instruments_exchange_date
    ON instruments(exchange, snapshot_date);
