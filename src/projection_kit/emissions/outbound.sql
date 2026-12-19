-- Outbox.install substitutes validated identifiers and selected column expressions.
CREATE TABLE IF NOT EXISTS {queue} (
    id text PRIMARY KEY,
    delivery_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    changes jsonb
);
ALTER TABLE {queue}
    ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    ADD COLUMN IF NOT EXISTS retry_seconds integer NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS "{name}_ready" ON {queue} (available_at, delivery_id);

CREATE OR REPLACE FUNCTION {function}() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    patch jsonb;
BEGIN
    IF TG_OP <> 'DELETE' THEN
        -- Direct column references fail on schema drift. Never serialize the whole row.
        SELECT jsonb_object_agg(field, after_value) INTO patch
        FROM (VALUES {values}) AS selected(field, after_value, before_value)
        -- JSONB equality treats 1 and 1.0 as equal even inside nested objects.
        WHERE TG_OP = 'INSERT'
           OR after_value::text COLLATE "C" IS DISTINCT FROM before_value::text;
        IF patch IS NULL THEN
            RETURN NULL;
        END IF;
    END IF;

    -- SQL NULL removes the record. JSON null in an object clears only that field.
    INSERT INTO {queue} AS pending (id, changes)
    VALUES (COALESCE(NEW.{key}, OLD.{key}), patch)
    ON CONFLICT (id) DO UPDATE
        SET delivery_id = DEFAULT,
            changes = COALESCE(pending.changes, '{{}}'::jsonb) || EXCLUDED.changes,
            available_at = DEFAULT, retry_seconds = DEFAULT;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS "{name}" ON {source};
CREATE TRIGGER "{name}" AFTER INSERT OR UPDATE OR DELETE ON {source}
FOR EACH ROW EXECUTE FUNCTION {function}();
