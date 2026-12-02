-- Wallet linkage stores public identity and explicit live-trading state only.
-- No seed phrase, private key, wallet auth token, or signing secret is stored here.
CREATE TABLE IF NOT EXISTS paper_wallet_links (
  wallet_link_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_id UUID NOT NULL REFERENCES paper_accounts(account_id),
  public_key TEXT NOT NULL CHECK (length(public_key) BETWEEN 32 AND 64),
  wallet_provider TEXT NOT NULL CHECK (wallet_provider IN ('mobile_wallet_adapter','wallet_standard','manual_watch_only')),
  cluster TEXT NOT NULL CHECK (cluster IN ('mainnet-beta','devnet')),
  verification_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (verification_status IN ('pending','verified','revoked')),
  verification_signature TEXT,
  verified_at TIMESTAMPTZ,
  linked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  revoked_at TIMESTAMPTZ,
  UNIQUE(account_id,public_key),
  CHECK ((verification_status='verified') = (verified_at IS NOT NULL)),
  CHECK ((verification_status='revoked') = (revoked_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS paper_wallet_links_account_idx
  ON paper_wallet_links(account_id,linked_at DESC);

CREATE TABLE IF NOT EXISTS live_execution_controls (
  account_id UUID PRIMARY KEY REFERENCES paper_accounts(account_id),
  mode TEXT NOT NULL DEFAULT 'disabled'
    CHECK (mode IN ('disabled','observe_only','armed')),
  cluster TEXT NOT NULL DEFAULT 'mainnet-beta'
    CHECK (cluster IN ('mainnet-beta','devnet')),
  max_trade_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (max_trade_sol >= 0),
  max_daily_loss_sol NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (max_daily_loss_sol >= 0),
  max_open_positions INTEGER NOT NULL DEFAULT 0 CHECK (max_open_positions >= 0),
  require_wallet_confirmation BOOLEAN NOT NULL DEFAULT TRUE,
  armed_by_user BOOLEAN NOT NULL DEFAULT FALSE,
  armed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK ((mode='armed') = (armed_by_user AND armed_at IS NOT NULL)),
  CHECK (mode <> 'armed' OR (max_trade_sol > 0 AND max_daily_loss_sol > 0 AND max_open_positions > 0))
);

-- Every paper account receives an explicit disabled live-control row by default.
CREATE OR REPLACE FUNCTION ensure_live_execution_control_row()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO live_execution_controls(account_id,mode,cluster,max_trade_sol,max_daily_loss_sol,max_open_positions)
  VALUES(NEW.account_id,'disabled','mainnet-beta',0,0,0)
  ON CONFLICT(account_id) DO NOTHING;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS paper_account_live_controls_default ON paper_accounts;
CREATE TRIGGER paper_account_live_controls_default
AFTER INSERT ON paper_accounts
FOR EACH ROW EXECUTE FUNCTION ensure_live_execution_control_row();

INSERT INTO live_execution_controls(account_id,mode,cluster,max_trade_sol,max_daily_loss_sol,max_open_positions)
SELECT account_id,'disabled','mainnet-beta',0,0,0 FROM paper_accounts
ON CONFLICT(account_id) DO NOTHING;
