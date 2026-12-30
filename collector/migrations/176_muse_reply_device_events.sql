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
