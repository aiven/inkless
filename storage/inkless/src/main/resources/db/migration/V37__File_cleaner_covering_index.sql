-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/

-- Include the object key column in the file cleaner's partial index so FindFilesToDeleteJob can
-- run as an Index-Only Scan instead of fetching up to 20,001 heap rows per cycle.
--
-- V38 drops the superseded V25 partial index in a separate transaction so a lock timeout on the
-- drop doesn't roll back this index build.
--
-- OPERATOR IMPACT. Creating this partial index scans the files table under a SHARE lock (blocking
-- concurrent file commits) because Flyway runs each migration in a transaction where CONCURRENTLY
-- isn't allowed. To avoid the write lock on large tables, create the same index concurrently before
-- upgrading. Checking the catalog before running CREATE INDEX skips the SHARE lock completely when
-- the index already exists. If a failed concurrent build left an invalid index behind, the validity
-- check below rolls V37 back so V38 doesn't drop V25. Drop the invalid index and let the broker
-- retry V37 cleanly.
--
-- Older brokers that still select the file identifier and bind the state parameter keep V25
-- behavior (regular Index Scan on custom plans only) until they upgrade.

SET LOCAL lock_timeout = '5s';

DO $$
BEGIN
    IF to_regclass(format('%I.files_by_marked_for_deletion_deleting_covering_idx', current_schema())) IS NULL THEN
        EXECUTE 'CREATE INDEX files_by_marked_for_deletion_deleting_covering_idx '
             || 'ON files (marked_for_deletion_at) INCLUDE (object_key) WHERE state = ''deleting''';
    END IF;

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
        RAISE EXCEPTION 'V37 covering partial index is missing or invalid; drop it and retry migration';
    END IF;
END
$$;
