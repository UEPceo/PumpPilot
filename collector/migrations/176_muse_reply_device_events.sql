-- Allow explicit user-mediated WhatsApp replies to enter the durable device outbox.
-- Replies are never scraped from WhatsApp: Android only submits text the user shares to PumpPilot.
ALTER TABLE collector_device_events
  DROP CONSTRAINT IF EXISTS collector_device_events_event_type_check;
ALTER TABLE collector_device_events
  ADD CONSTRAINT collector_device_events_event_type_check
  CHECK (event_type IN (
    'monitor.alert.opened','monitor.alert.escalated','monitor.alert.recovered',
    'muse.reply.received'
  ));

ALTER TABLE collector_device_events
  DROP CONSTRAINT IF EXISTS collector_device_events_source_check;
ALTER TABLE collector_device_events
  ADD CONSTRAINT collector_device_events_source_check
  CHECK (source IN ('monitor','muse'));

ALTER TABLE collector_device_events
  ADD COLUMN IF NOT EXISTS device_session_id UUID
  REFERENCES collector_device_sessions(session_id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS collector_device_events_device_session_idx
  ON collector_device_events(device_session_id,cursor)
  WHERE device_session_id IS NOT NULL;
