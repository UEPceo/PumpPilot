-- Immutable OHLCV bars from an explicitly identified external provider.
CREATE TABLE IF NOT EXISTS collector_ohlcv_poll_state (
  pair_address TEXT PRIMARY KEY,
  token_mint TEXT NOT NULL,
  last_polled_at TIMESTAMPTZ,
  last_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (last_status IN ('pending','ok','empty','error')),
  last_error TEXT,
  candle_count INTEGER NOT NULL DEFAULT 0 CHECK (candle_count >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS collector_ohlcv_poll_priority_idx
  ON collector_ohlcv_poll_state(last_polled_at ASC NULLS FIRST);

CREATE TABLE IF NOT EXISTS collector_ohlcv_candles (
  pair_address TEXT NOT NULL,
  token_mint TEXT NOT NULL,
  timeframe_seconds INTEGER NOT NULL CHECK (timeframe_seconds IN (60,300,900)),
  candle_opened_at TIMESTAMPTZ NOT NULL,
  open_usd NUMERIC(38,18) NOT NULL CHECK (open_usd > 0),
  high_usd NUMERIC(38,18) NOT NULL CHECK (high_usd > 0),
  low_usd NUMERIC(38,18) NOT NULL CHECK (low_usd > 0),
  close_usd NUMERIC(38,18) NOT NULL CHECK (close_usd > 0),
  volume_usd NUMERIC(38,18) NOT NULL CHECK (volume_usd >= 0),
  provider TEXT NOT NULL CHECK (provider='geckoterminal'),
  fetched_at TIMESTAMPTZ NOT NULL,
  raw_payload JSONB NOT NULL,
  PRIMARY KEY(pair_address,timeframe_seconds,candle_opened_at),
  CHECK (high_usd >= GREATEST(open_usd,close_usd,low_usd)),
  CHECK (low_usd <= LEAST(open_usd,close_usd,high_usd))
);
CREATE INDEX IF NOT EXISTS collector_ohlcv_candles_mint_time_idx
  ON collector_ohlcv_candles(token_mint,timeframe_seconds,candle_opened_at DESC);
CREATE INDEX IF NOT EXISTS collector_ohlcv_candles_pair_time_idx
  ON collector_ohlcv_candles(pair_address,timeframe_seconds,candle_opened_at DESC);
