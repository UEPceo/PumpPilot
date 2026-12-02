-- Continuous strategy-quality supervision. Reports are append-only; current state is a compact pointer.
ALTER TABLE paper_accounts
  ADD COLUMN IF NOT EXISTS strategy_health_status TEXT NOT NULL DEFAULT 'insufficient_data'
    CHECK (strategy_health_status IN ('insufficient_data','healthy','degraded','critical')),
  ADD COLUMN IF NOT EXISTS strategy_health_updated_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS strategy_health_reason TEXT;

CREATE TABLE IF NOT EXISTS paper_strategy_health_reports (
  report_id BIGSERIAL PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  status TEXT NOT NULL CHECK (status IN ('insufficient_data','healthy','degraded','critical')),
  recent_trade_count INTEGER NOT NULL CHECK (recent_trade_count >= 0),
  baseline_trade_count INTEGER NOT NULL CHECK (baseline_trade_count >= 0),
  recent_mean_return NUMERIC(24,12),
  baseline_mean_return NUMERIC(24,12),
  recent_profit_factor NUMERIC(24,12),
  baseline_profit_factor NUMERIC(24,12),
  recent_win_rate NUMERIC(8,6),
  recent_mean_profit_score NUMERIC(8,4),
  recent_max_drawdown NUMERIC(8,6),
  recommended_action TEXT NOT NULL CHECK (recommended_action IN ('observe','maintain','reduce_new_risk','freeze_new_entries')),
  reasons JSONB NOT NULL CHECK (jsonb_typeof(reasons)='array'),
  evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(account_id,evaluated_at)
);
CREATE INDEX IF NOT EXISTS paper_strategy_health_reports_account_time_idx
  ON paper_strategy_health_reports(account_id,evaluated_at DESC);

ALTER TABLE paper_strategy_health_reports
  ADD COLUMN IF NOT EXISTS shadow_5m_count INTEGER NOT NULL DEFAULT 0 CHECK (shadow_5m_count >= 0),
  ADD COLUMN IF NOT EXISTS shadow_5m_mean_return NUMERIC(24,12),
  ADD COLUMN IF NOT EXISTS shadow_15m_count INTEGER NOT NULL DEFAULT 0 CHECK (shadow_15m_count >= 0),
  ADD COLUMN IF NOT EXISTS shadow_15m_mean_return NUMERIC(24,12);
