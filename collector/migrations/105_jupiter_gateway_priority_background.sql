-- Priority classes grew to five (exit/entry/route/ladder/background,
-- 0..4) when hot route quotes got their own class in #590, but the
-- queue CHECK still allowed 0..3: every background ticket insert
-- raised CheckViolation, failed the whole route-quote cycle and
-- forced the 60 s poll delay that starved hot route quotes past
-- their 120 s freshness bound (2026-12-17).
ALTER TABLE jupiter_gateway_queue
    DROP CONSTRAINT IF EXISTS jupiter_gateway_queue_priority_check;
ALTER TABLE jupiter_gateway_queue
    ADD CONSTRAINT jupiter_gateway_queue_priority_check
    CHECK (priority BETWEEN 0 AND 4);
-- Grant counters were shifted one class (route counted as ladder,
-- ladder as background, background never counted).
ALTER TABLE jupiter_gateway_state
    ADD COLUMN IF NOT EXISTS grants_route bigint NOT NULL DEFAULT 0;
