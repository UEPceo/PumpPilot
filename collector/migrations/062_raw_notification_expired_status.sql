-- Allow the raw-retention loop to mark orphaned pending notifications as
-- expired. Rows in 'pending' / 'transaction_unavailable' are never retried
-- once they pass PENDING_MAX_AGE_SECONDS (15 minutes by default), and the
-- terminal-only retention loop never touches them, so they accumulated
-- forever. 'expired' is a terminal status: the existing retention delete
-- removes expired rows after the terminal retention window.
-- This migration changes no data; it only widens the status check.
ALTER TABLE collector_raw_notifications
  DROP CONSTRAINT IF EXISTS collector_raw_notifications_decode_status_check;

ALTER TABLE collector_raw_notifications
  ADD CONSTRAINT collector_raw_notifications_decode_status_check
  CHECK (decode_status IN (
    'pending', 'decoded', 'no_matching_instruction', 'failed_transaction',
    'transaction_unavailable', 'decode_error', 'expired'
  ));
