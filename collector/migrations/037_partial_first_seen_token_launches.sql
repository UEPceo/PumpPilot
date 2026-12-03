-- Trade observations can discover a Pump mint before its create instruction is observed.
-- Unknown creator and true creation time remain NULL; do not infer them from the trader.
ALTER TABLE token_launches ALTER COLUMN creator DROP NOT NULL;
ALTER TABLE token_launches ALTER COLUMN created_slot DROP NOT NULL;
