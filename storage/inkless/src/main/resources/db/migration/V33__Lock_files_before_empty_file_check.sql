-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/

CREATE FUNCTION delete_records_unmarked_v1(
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

    CREATE TEMPORARY TABLE IF NOT EXISTS affected_files (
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
END;
$$
;

CREATE FUNCTION mark_empty_affected_files_v1(
    arg_now TIMESTAMP WITH TIME ZONE
)
RETURNS VOID LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    IF to_regclass('pg_temp.affected_files') IS NULL THEN
        RETURN;
    END IF;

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

    DELETE FROM affected_files;
END;
$$
;

CREATE OR REPLACE FUNCTION delete_records_v1(
    arg_now TIMESTAMP WITH TIME ZONE,
    arg_requests delete_records_request_v1[]
)
RETURNS SETOF delete_records_response_v1 LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    RETURN QUERY SELECT * FROM delete_records_unmarked_v1(arg_now, arg_requests);
    PERFORM mark_empty_affected_files_v1(arg_now);
END;
$$
;

CREATE OR REPLACE FUNCTION enforce_retention_v2(
    arg_now TIMESTAMP WITH TIME ZONE,
    arg_requests enforce_retention_request_v1[],
    max_batches_per_request INT DEFAULT 0
)
RETURNS SETOF enforce_retention_response_v1 LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    l_request RECORD;
    l_log logs%ROWTYPE;
    l_base_offset_of_first_batch_to_keep offset_nullable_t;
    l_capped_offset offset_nullable_t;
    l_batches_deleted INT;
    l_bytes_deleted BIGINT;
    l_delete_records_response delete_records_response_v1;
BEGIN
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
        INTO l_log;

        IF NOT FOUND THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                'unknown_topic_or_partition',
                NULL,
                NULL,
                NULL
            )::enforce_retention_response_v1;
            CONTINUE;
        END IF;

        l_base_offset_of_first_batch_to_keep := NULL;

        IF l_request.retention_bytes >= 0
            OR l_request.retention_ms >= 0
        THEN
            -- If the oldest retained batch, the one at the log start, passes each enabled policy, nothing
            -- is deletable and the function skips the boundary scan. The log row summarizes the oldest
            -- batch. Its reverse-aggregated size equals the total log size, and its effective timestamp
            -- is the earliest batch timestamp on the log row, which V20 maintains. V20 fills that
            -- timestamp lazily, and a null value means unknown. A null value doesn't prove anything, and
            -- the function must scan.
            -- Reading these values unlocked never over-deletes, because the short-circuit only skips
            -- work. For time, the decision is stable. Commits append newer batches at the head and
            -- deletes only make the oldest batch newer, so a proven "nothing to delete" remains correct.
            -- For size, a concurrent commit can grow the log size past the retention byte limit right
            -- after this read. That only defers the delete to the next enforcement cycle, like the
            -- unlocked boundary scan that follows, which also decides on a snapshot.
            IF NOT (
                (l_request.retention_bytes < 0 OR l_log.byte_size <= l_request.retention_bytes)
                AND (l_request.retention_ms < 0
                    OR (l_log.earliest_batch_timestamp IS NOT NULL
                        AND l_log.earliest_batch_timestamp >= (EXTRACT(EPOCH FROM arg_now AT TIME ZONE 'UTC') * 1000)::BIGINT - l_request.retention_ms))
            ) THEN
                WITH selected_log AS (
                    SELECT byte_size
                    FROM logs
                    WHERE topic_id = l_request.topic_id
                        AND partition = l_request.partition
                        AND deleted_at IS NULL
                ),
                -- Scan only the oldest batches, one more than the per-request batch cap. The retention
                -- boundary can't sit deeper than the cap because the function caps the delete there
                -- anyway. Scanning further only to compute a boundary that the cap then clamps is the
                -- O(depth) cost this limit removes. The LIMIT applies to the base-table scan, before the
                -- window, so it reads the covering index on the last offset index-only, in O(cap) reads.
                -- A LIMIT outside the window would let the running SUM scan the whole partition first.
                -- A zero cap gives LIMIT NULL, which keeps the original unbounded full scan.
                limited_batches AS (
                    SELECT b.topic_id, b.partition, b.last_offset, b.base_offset, b.byte_size,
                        batch_timestamp(b.timestamp_type, b.batch_max_timestamp, b.log_append_timestamp) AS effective_timestamp
                    FROM batches b
                    WHERE b.topic_id = l_request.topic_id
                        AND b.partition = l_request.partition
                    ORDER BY b.topic_id, b.partition, b.last_offset
                    -- Cast to bigint before adding one so a cap at the maximum int value doesn't overflow int.
                    LIMIT (CASE WHEN max_batches_per_request > 0 THEN max_batches_per_request::bigint + 1 ELSE NULL END)
                ),
                augmented_batches AS (
                    -- For retention by size, each batch gets the number of bytes the log would have if it
                    -- kept this batch and the later batches. That number is the reverse aggregated size,
                    -- counted from the end to the beginning. The following table shows an example.
                    --     Batch size | Aggregated | Reverse aggregated |
                    --     (in order) | size       | size               |
                    --              1 |          1 |   10 -  1 + 1 = 10 |
                    --              2 | 1 + 2 =  3 |   10 -  3 + 2 =  9 |
                    --              3 | 3 + 3 =  6 |   10 -  6 + 3 =  7 |
                    --              4 | 6 + 4 = 10 |   10 - 10 + 4 =  4 |
                    -- The reverse aggregated size equals the aggregated size under a reversed sort order.
                    -- Sorting in reverse explicitly might be costly, and the formula avoids that sort. The
                    -- formula is exact over the window because the limited batch set holds the oldest
                    -- batches in offset order. The running SUM is the true cumulative size of each leading
                    -- run of batches, and the size on the selected log row is the true total.
                    -- For retention by time, each batch gets its effective timestamp.
                    SELECT topic_id, partition, last_offset, base_offset,
                        (SELECT byte_size FROM selected_log)
                            - SUM(byte_size) OVER (ORDER BY topic_id, partition, last_offset)
                            + byte_size
                            AS reverse_agg_byte_size,
                        effective_timestamp
                    FROM limited_batches
                )
                SELECT base_offset
                FROM augmented_batches
                WHERE (l_request.retention_bytes < 0 OR reverse_agg_byte_size <= l_request.retention_bytes)
                    AND (l_request.retention_ms < 0 OR effective_timestamp >= (EXTRACT(EPOCH FROM arg_now AT TIME ZONE 'UTC') * 1000)::BIGINT - l_request.retention_ms)
                ORDER BY topic_id, partition, last_offset
                LIMIT 1
                INTO l_base_offset_of_first_batch_to_keep;

                -- If no batch in the scanned window complies, the high watermark plus the cap probe stays
                -- correct in either case:
                --   (a) A real delete-everything. Fewer than cap+1 batches exist and none comply, so the
                --       function deletes up to the high watermark.
                --   (b) The boundary sits deeper than the cap. At least cap+1 batches are deletable. The high
                --       watermark alone would delete them all. The cap probe that follows re-clamps to
                --       exactly the cap: this pass deletes cap batches and the next pass advances. None of the
                --       first cap+1 batches complied, so the first cap batches are provably deletable and
                --       this pass never over-deletes.
                l_base_offset_of_first_batch_to_keep := COALESCE(l_base_offset_of_first_batch_to_keep, l_log.high_watermark);
            END IF;
        END IF;

        -- If retention is off or the oldest batch passes each enabled policy, nothing is deletable. The
        -- function reports the log start offset from the earlier unlocked read and skips the lock. This
        -- branch is the steady-state hot path. Locking the logs row here would serialize a concurrent file
        -- commit on the partition for no benefit, since this pass doesn't delete anything. The reported
        -- offset is informational, for trace logging in RetentionEnforcer, and a concurrent commit or
        -- delete can't invalidate a "nothing to delete" decision. If a concurrent delete removed the log,
        -- this branch reports success with 0 deleted rather than an unknown topic or partition error.
        -- That result is harmless because the log delete proceeds anyway.
        IF l_base_offset_of_first_batch_to_keep IS NULL THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                NULL,
                0,
                0::BIGINT,
                l_log.log_start_offset
            )::enforce_retention_response_v1;
            CONTINUE;
        END IF;

        -- Take the lock only now, for the short delete. The function computed the boundary without
        -- the lock. The delete re-clamps to the current log start, so a concurrent commit, which
        -- appends at the head, or a concurrent delete, which advances the log start at the tail,
        -- can't cause over-deletion.
        SELECT *
        FROM logs
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND deleted_at IS NULL
        INTO l_log
        FOR UPDATE;

        -- A concurrent delete can remove the log between the unlocked scan and this lock.
        IF NOT FOUND THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                'unknown_topic_or_partition',
                NULL, NULL, NULL
            )::enforce_retention_response_v1;
            CONTINUE;
        END IF;

        -- Enforce the per-request batch cap against the CURRENT rows. Probe for the deletable batch one
        -- past the cap instead of counting the deletable batches. OFFSET walks at most that many index
        -- entries. The function then holds the lock for O(cap), not O(deletable). Counting the whole
        -- deletable set here would reintroduce an O(depth) scan under the lock and defeat the point of
        -- computing the boundary unlocked.
        IF max_batches_per_request > 0 THEN
            SELECT base_offset
            FROM batches
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition
                AND last_offset < l_base_offset_of_first_batch_to_keep
            ORDER BY topic_id, partition, last_offset
            LIMIT 1 OFFSET max_batches_per_request
            INTO l_capped_offset;

            IF l_capped_offset IS NOT NULL THEN
                l_base_offset_of_first_batch_to_keep := l_capped_offset;
            END IF;
        END IF;

        -- Recount under the lock so the reported counts match exactly what the delete removes.
        SELECT COUNT(*), SUM(byte_size)
        FROM batches
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND last_offset < l_base_offset_of_first_batch_to_keep
        INTO l_batches_deleted, l_bytes_deleted;

        SELECT *
        FROM delete_records_unmarked_v1(
            arg_now,
            array[ROW(
                l_request.topic_id,
                l_request.partition,
                l_base_offset_of_first_batch_to_keep
            )::delete_records_request_v1]
        )
        INTO l_delete_records_response;

        IF l_delete_records_response.error IS DISTINCT FROM NULL THEN
            RAISE 'delete_records_unmarked_v1 returned unexpected error: %', l_delete_records_response;
        END IF;

        RETURN NEXT (
            l_request.topic_id,
            l_request.partition,
            NULL::enforce_retention_response_error_v1,
            COALESCE(l_batches_deleted, 0),
            COALESCE(l_bytes_deleted, 0),
            l_delete_records_response.log_start_offset
        )::enforce_retention_response_v1;
    END LOOP;

    PERFORM mark_empty_affected_files_v1(arg_now);
END;
$$
;

CREATE OR REPLACE FUNCTION prune_batches_below_highest_tiered_offset_v2(
    arg_now TIMESTAMP WITH TIME ZONE,
    arg_requests prune_batches_below_highest_tiered_offset_request_v1[],
    max_batches_per_request INT DEFAULT 0
)
    RETURNS SETOF prune_batches_below_highest_tiered_offset_response_v2 LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    l_request RECORD;
    l_log logs%ROWTYPE;
    l_bootstrap_required BOOLEAN;
    l_base_offset_of_first_batch_to_keep offset_nullable_t;
    l_capped_offset offset_nullable_t;
    l_batches_deleted INT;
    l_bytes_deleted BIGINT;
    l_delete_records_response delete_records_response_v1;
BEGIN
    FOR l_request IN
        SELECT *
        FROM unnest(arg_requests)
        ORDER BY topic_id, partition
    LOOP
        SELECT *
        FROM logs
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND deleted_at IS NULL
        INTO l_log;

        IF NOT FOUND THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                NULL,
                'unknown_topic_or_partition'::prune_batches_below_highest_tiered_offset_error_v1,
                NULL,
                NULL
            )::prune_batches_below_highest_tiered_offset_response_v2;
            CONTINUE;
        END IF;

        IF l_log.log_start_offset > l_request.highest_tiered_offset
            AND l_log.remote_log_start_offset IS NOT NULL
        THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                l_log.log_start_offset,
                'none'::prune_batches_below_highest_tiered_offset_error_v1,
                0,
                0::BIGINT
            )::prune_batches_below_highest_tiered_offset_response_v2;
            CONTINUE;
        END IF;

        -- The preceding check only catches a tiered frontier past every remaining batch. The oldest
        -- remaining batch can still straddle it (a multi-record or coalesced batch only partially
        -- tiered), so the log start sitting at or before the tiered frontier doesn't by itself mean
        -- a batch is deletable. Probe the keep-offset unlocked, mirroring retention enforcement's
        -- unlocked boundary scan: commits only append past the tiered frontier and deletes only
        -- advance the log start, so a stale "nothing to delete" read here only defers the delete to
        -- the next pass. Bootstrap still needs the lock even when nothing is deletable, so this only
        -- short-circuits an already-bootstrapped partition.
        IF l_log.remote_log_start_offset IS NOT NULL THEN
            SELECT base_offset
            FROM batches
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition
                AND last_offset > l_request.highest_tiered_offset
            ORDER BY topic_id, partition, last_offset
            LIMIT 1
            INTO l_base_offset_of_first_batch_to_keep;

            IF l_base_offset_of_first_batch_to_keep IS NOT NULL
                AND l_base_offset_of_first_batch_to_keep <= l_log.log_start_offset
            THEN
                RETURN NEXT (
                    l_request.topic_id,
                    l_request.partition,
                    l_log.log_start_offset,
                    'none'::prune_batches_below_highest_tiered_offset_error_v1,
                    0,
                    0::BIGINT
                )::prune_batches_below_highest_tiered_offset_response_v2;
                CONTINUE;
            END IF;
        END IF;

        SELECT *
        FROM logs
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND deleted_at IS NULL
        INTO l_log
        FOR UPDATE;

        IF NOT FOUND THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                NULL,
                'unknown_topic_or_partition'::prune_batches_below_highest_tiered_offset_error_v1,
                NULL,
                NULL
            )::prune_batches_below_highest_tiered_offset_response_v2;
            CONTINUE;
        END IF;

        l_bootstrap_required := l_log.remote_log_start_offset IS NULL;

        IF l_bootstrap_required THEN
            UPDATE logs
            SET remote_log_start_offset = l_log.log_start_offset
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition;
        END IF;

        -- Batch starts increase with batch ends, so the first index entry past the tiered offset is the
        -- batch to keep. An aggregate over the start column can't walk the covering index in order and
        -- reads the whole untiered tail under the logs row lock.
        SELECT base_offset
        FROM batches
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND last_offset > l_request.highest_tiered_offset
        ORDER BY topic_id, partition, last_offset
        LIMIT 1
        INTO l_base_offset_of_first_batch_to_keep;

        IF l_base_offset_of_first_batch_to_keep IS NULL THEN
            l_base_offset_of_first_batch_to_keep := LEAST(
                l_log.high_watermark,
                l_request.highest_tiered_offset + 1
            );
        END IF;

        IF l_base_offset_of_first_batch_to_keep <= l_log.log_start_offset THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                l_log.log_start_offset,
                'none'::prune_batches_below_highest_tiered_offset_error_v1,
                0,
                0::BIGINT
            )::prune_batches_below_highest_tiered_offset_response_v2;
            CONTINUE;
        END IF;

        IF max_batches_per_request > 0 THEN
            SELECT base_offset
            FROM batches
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition
                AND last_offset < l_base_offset_of_first_batch_to_keep
            ORDER BY topic_id, partition, last_offset
            LIMIT 1 OFFSET max_batches_per_request
            INTO l_capped_offset;

            IF l_capped_offset IS NOT NULL THEN
                l_base_offset_of_first_batch_to_keep := l_capped_offset;
            END IF;
        END IF;

        SELECT COUNT(*), COALESCE(SUM(byte_size), 0)
        FROM batches
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND last_offset < l_base_offset_of_first_batch_to_keep
        INTO l_batches_deleted, l_bytes_deleted;

        SELECT *
        FROM delete_records_unmarked_v1(
            arg_now,
            array[ROW(
                l_request.topic_id,
                l_request.partition,
                l_base_offset_of_first_batch_to_keep
            )::delete_records_request_v1]
        )
        INTO l_delete_records_response;

        IF l_delete_records_response.error IS DISTINCT FROM NULL THEN
            RAISE 'delete_records_unmarked_v1 returned unexpected error: %', l_delete_records_response;
        END IF;

        RETURN NEXT (
            l_request.topic_id,
            l_request.partition,
            l_delete_records_response.log_start_offset,
            'none'::prune_batches_below_highest_tiered_offset_error_v1,
            COALESCE(l_batches_deleted, 0),
            COALESCE(l_bytes_deleted, 0)
        )::prune_batches_below_highest_tiered_offset_response_v2;
    END LOOP;

    PERFORM mark_empty_affected_files_v1(arg_now);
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
