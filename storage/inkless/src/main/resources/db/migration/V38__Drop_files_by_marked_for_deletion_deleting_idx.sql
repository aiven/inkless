-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/

-- Drop the V25 partial index, superseded by the V37 covering partial index.
--
-- Separate from V37 on purpose. Flyway runs one migration per transaction, so a lock timeout on
-- this DROP only retries the drop and leaves V37 intact.
--
-- Refuse to drop V25 unless V37 exists on files and is valid, so a failed pre-upgrade concurrent
-- build that V37 skipped by name can't leave the file cleaner without a usable index.
--
-- Operators can remove this lock from the upgrade path by confirming V37 is valid and dropping
-- the V25 index concurrently before upgrading.

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = current_schema()
          AND c.relname = 'files_by_marked_for_deletion_deleting_covering_idx'
          AND i.indrelid = format('%I.files', current_schema())::regclass
          AND i.indisvalid
    ) THEN
        RAISE EXCEPTION 'Refusing to drop V25 index: V37 covering partial index is missing or invalid';
    END IF;

    EXECUTE format('DROP INDEX IF EXISTS %I.files_by_marked_for_deletion_deleting_idx', current_schema());
END
$$;
