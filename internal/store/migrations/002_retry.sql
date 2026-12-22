-- due_at is when an event may next be claimed. For a pending event that is the
-- next attempt; for one being delivered it is when the worker's lease ends.
ALTER TABLE events ADD COLUMN due_at TIMESTAMPTZ NOT NULL DEFAULT now();
UPDATE events SET due_at = lease_until WHERE lease_until IS NOT NULL;
ALTER TABLE events DROP COLUMN lease_until;

-- attempts never goes down because it fences stale workers. A replay stores its
-- current value here instead, which gives the event a fresh retry budget.
ALTER TABLE events ADD COLUMN attempts_before_replay INT NOT NULL DEFAULT 0;

DROP INDEX events_queue_idx;
CREATE INDEX events_due_idx ON events (due_at) WHERE status IN ('pending', 'delivering');
CREATE INDEX events_failed_idx ON events (received_at DESC) WHERE status = 'failed';
