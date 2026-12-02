-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/

CREATE OR REPLACE FUNCTION delete_records_v1(
    arg_now TIMESTAMP WITH TIME ZONE,
    arg_requests delete_records_request_v1[]
)
RETURNS SETOF delete_records_response_v1 LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    l_request RECORD;
    l_log RECORD;
    l_converted_offset BIGINT = -1;
    l_deleted_bytes BIGINT;
BEGIN

    DROP TABLE IF EXISTS affected_files;
    CREATE TEMPORARY TABLE affected_files (
        file_id BIGINT PRIMARY KEY
    )
    ON COMMIT DROP;

    FOR l_request IN
        SELECT *
        FROM unnest(arg_requests)
        ORDER BY topic_id, partition  -- ordering is important to prevent deadlocks
    LOOP
        SELECT *
        FROM logs
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND deleted_at IS NULL
        FOR UPDATE
        INTO l_log;

        IF NOT FOUND THEN
            RETURN NEXT (l_request.topic_id, l_request.partition, 'unknown_topic_or_partition', NULL)::delete_records_response_v1;
            CONTINUE;
        END IF;

        l_converted_offset = CASE
            -- -1 is the Kafka high watermark sentinel in DeleteRecords requests.
            WHEN l_request.offset = -1 THEN l_log.high_watermark
            ELSE l_request.offset
        END;

        IF l_converted_offset < 0 OR l_converted_offset > l_log.high_watermark THEN
            RETURN NEXT (l_request.topic_id, l_request.partition, 'offset_out_of_range', NULL)::delete_records_response_v1;
            CONTINUE;
        END IF;

        l_converted_offset = GREATEST(l_converted_offset, l_log.log_start_offset);

        WITH deleted_batches AS (
           DELETE FROM batches
           WHERE topic_id = l_log.topic_id
               AND partition = l_log.partition
               AND last_offset < l_converted_offset
           RETURNING file_id, byte_size
        ),
        _1 AS (
            INSERT INTO affected_files (file_id)
            SELECT DISTINCT file_id
            FROM deleted_batches
            ON CONFLICT DO NOTHING
        )
        SELECT COALESCE(SUM(byte_size), 0)
        FROM deleted_batches
        INTO l_deleted_bytes;

        UPDATE logs
        SET log_start_offset = l_converted_offset,
            byte_size = byte_size - l_deleted_bytes,
            -- Recompute only when the delete advanced the log start (the oldest retained batch changed).
            -- The subquery returns NULL when the log is now empty, which is the correct "unknown" state.
            earliest_batch_timestamp = CASE
                WHEN l_converted_offset > l_log.log_start_offset THEN (
                    SELECT batch_timestamp(b.timestamp_type, b.batch_max_timestamp, b.log_append_timestamp)
                    FROM batches b
                    WHERE b.topic_id = l_log.topic_id
                        AND b.partition = l_log.partition
                    ORDER BY b.topic_id, b.partition, b.last_offset
                    LIMIT 1
                )
                ELSE earliest_batch_timestamp
            END
        WHERE topic_id = l_log.topic_id
            AND partition = l_log.partition;

        RETURN NEXT (l_request.topic_id, l_request.partition, NULL, l_converted_offset)::delete_records_response_v1;
    END LOOP;

    -- Concurrent deletes on different partitions of one WAL file can't see each other's
    -- uncommitted deletes under READ COMMITTED. Without this lock, each one finds the other's
    -- batches, neither marks the file, and the file leaks in the uploaded state. The
    -- transaction that locks last sees every earlier delete committed.
    PERFORM 1
    FROM files
    WHERE file_id IN (SELECT file_id FROM affected_files)
    ORDER BY file_id
    FOR UPDATE;

    PERFORM mark_file_to_delete_v1(arg_now, file_id)
    FROM (
        SELECT DISTINCT af.file_id
        FROM affected_files AS af
        WHERE NOT EXISTS (
            SELECT 1
            FROM batches AS b
            WHERE b.file_id = af.file_id
        )
    );
END;
$$
;

-- Brokers from older releases still call this function during a rolling upgrade, so it takes the
-- same files lock as the delete records function.
CREATE OR REPLACE FUNCTION prune_batches_below_highest_tiered_offset_v1(
    arg_now TIMESTAMP WITH TIME ZONE,
    arg_requests prune_batches_below_highest_tiered_offset_request_v1[]
)
    RETURNS SETOF prune_batches_below_highest_tiered_offset_response_v1 LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    l_request prune_batches_below_highest_tiered_offset_request_v1;
    l_deleted_file_ids BIGINT[];
    l_affected_file_ids BIGINT[] = ARRAY[]::BIGINT[];
    l_deleted_bytes BIGINT;
    l_new_log_start_offset BIGINT;
    l_log logs%ROWTYPE;
BEGIN
    IF arg_requests IS NOT NULL AND CARDINALITY(arg_requests) > 0 THEN
        PERFORM 1
        FROM logs l
        WHERE EXISTS(
            SELECT 1
            FROM unnest(arg_requests) AS r
            WHERE r.topic_id = l.topic_id AND r.partition = l.partition
        )
          AND l.deleted_at IS NULL
        ORDER BY l.topic_id, l.partition  -- ordering is important to prevent deadlocks
        FOR UPDATE;

        -- Freeze the pre-prune WAL start as the cross-tier earliest before pruning can advance it.
        -- Preserve an existing value because remote retention owns subsequent forward-only advances.
        UPDATE logs l
        SET remote_log_start_offset = l.log_start_offset
        WHERE l.remote_log_start_offset IS NULL
          AND l.deleted_at IS NULL
          AND EXISTS(
              SELECT 1
              FROM unnest(arg_requests) AS r
              WHERE r.topic_id = l.topic_id AND r.partition = l.partition
          );

        FOREACH l_request IN ARRAY arg_requests LOOP
            SELECT *
            FROM logs
            WHERE topic_id = l_request.topic_id
              AND partition = l_request.partition
              AND deleted_at IS NULL
            ORDER BY topic_id, partition
            FOR UPDATE
            INTO l_log;

            IF NOT FOUND THEN
                RETURN NEXT (
                    l_request.topic_id,
                    l_request.partition,
                    NULL,
                    'unknown_topic_or_partition'::prune_batches_below_highest_tiered_offset_error_v1
                )::prune_batches_below_highest_tiered_offset_response_v1;
                CONTINUE;
            END IF;

            WITH deleted AS (
                DELETE FROM batches
                    WHERE topic_id = l_request.topic_id
                        AND partition = l_request.partition
                        AND last_offset <= l_request.highest_tiered_offset
                    RETURNING file_id, byte_size
            )
            SELECT COALESCE(SUM(byte_size), 0), COALESCE(ARRAY_AGG(DISTINCT file_id), ARRAY[]::BIGINT[])
            FROM deleted
            INTO l_deleted_bytes, l_deleted_file_ids;

            l_affected_file_ids := l_affected_file_ids || l_deleted_file_ids;

            SELECT MIN(base_offset)
            FROM batches
            WHERE topic_id = l_request.topic_id
              AND partition = l_request.partition
            INTO l_new_log_start_offset;

            IF l_new_log_start_offset IS NULL THEN
                l_new_log_start_offset := LEAST(
                    l_log.high_watermark,
                    GREATEST(l_request.highest_tiered_offset + 1, l_log.log_start_offset)
                );
            ELSE
                l_new_log_start_offset := GREATEST(l_log.log_start_offset, l_new_log_start_offset);
            END IF;

            UPDATE logs
            SET log_start_offset = l_new_log_start_offset,
                byte_size = byte_size - l_deleted_bytes,
                -- Recompute only when the prune actually removed batches (the oldest retained batch changed).
                -- The subquery returns NULL when the log is now empty, which is the correct "unknown" state.
                earliest_batch_timestamp = CASE
                    WHEN CARDINALITY(l_deleted_file_ids) > 0 THEN (
                        SELECT batch_timestamp(b.timestamp_type, b.batch_max_timestamp, b.log_append_timestamp)
                        FROM batches b
                        WHERE b.topic_id = l_request.topic_id
                            AND b.partition = l_request.partition
                        ORDER BY b.topic_id, b.partition, b.last_offset
                        LIMIT 1
                    )
                    ELSE earliest_batch_timestamp
                END
            WHERE topic_id = l_request.topic_id AND partition = l_request.partition;

            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                l_new_log_start_offset,
                'none'::prune_batches_below_highest_tiered_offset_error_v1
            )::prune_batches_below_highest_tiered_offset_response_v1;
        END LOOP;

        -- Locking per request would take files in request order, which can deadlock with the
        -- functions that lock files in ascending ID order.
        PERFORM 1
        FROM files
        WHERE file_id = ANY(l_affected_file_ids)
        ORDER BY file_id
        FOR UPDATE;

        PERFORM mark_file_to_delete_v1(arg_now, af.file_id)
        FROM (SELECT DISTINCT unnest(l_affected_file_ids) AS file_id) AS af
        WHERE NOT EXISTS (
            SELECT 1
            FROM batches AS b
            WHERE b.file_id = af.file_id
        );
    END IF;
END;
$$
;
