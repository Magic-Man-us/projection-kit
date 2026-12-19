-- Only for the original ticket example. Run before Outbox.install in the same transaction.
DROP TRIGGER IF EXISTS queue_ticket_change ON tickets;
DROP FUNCTION IF EXISTS queue_ticket();
-- Upgrade the previous flag-only example without renumbering pending deliveries.
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'ticket_outbox'::regclass
               AND attname = 'is_open' AND NOT attisdropped) THEN
        ALTER TABLE ticket_outbox RENAME COLUMN is_open TO changes;
        ALTER TABLE ticket_outbox ALTER COLUMN changes TYPE jsonb
            USING CASE WHEN changes IS NOT NULL THEN jsonb_build_object('is_open', changes) END;
    END IF;
END;
$$;
