-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/
-- Skip unnecessary inner batch scans when a partition has no unread offsets or the request byte
-- budget is full after the first-batch grant. Skipped partitions still return their watermarks
-- and an empty batch array in request order. Otherwise identical to V28.
CREATE OR REPLACE FUNCTION find_batches_v2(
    arg_requests find_batches_request_v1[],
    fetch_max_bytes INT,
    max_batches_per_partition INT DEFAULT 0
)
RETURNS SETOF find_batches_response_v1 LANGUAGE plpgsql STABLE AS $$
DECLARE
    l_request RECORD;
    l_batch RECORD;
    l_global_bytes BIGINT := 0;
    l_partition_bytes BIGINT;
    l_partition_batch_count BIGINT;
    l_partition_batches batch_info_v1[];
BEGIN
    FOR l_request IN
        SELECT
            r.topic_id,
            r.partition,
            r.starting_offset,
            r.max_partition_fetch_bytes,
            l.log_start_offset,
            l.high_watermark,
            l.topic_name,
            CASE
                WHEN l.topic_id IS NULL THEN 'unknown_topic_or_partition'::find_batches_response_error_v1
                WHEN r.starting_offset < l.log_start_offset OR r.starting_offset > l.high_watermark
                    THEN 'offset_out_of_range'::find_batches_response_error_v1
                ELSE NULL
            END AS error
        FROM unnest(arg_requests) WITH ORDINALITY
            AS r(topic_id, partition, starting_offset, max_partition_fetch_bytes, ordinality)
        LEFT JOIN logs l ON r.topic_id = l.topic_id AND r.partition = l.partition AND l.deleted_at IS NULL
        ORDER BY r.ordinality
    LOOP
        IF l_request.error IS NOT NULL THEN
            RETURN NEXT (
                l_request.topic_id,
                l_request.partition,
                COALESCE(l_request.log_start_offset, -1)::offset_with_minus_one_t,
                COALESCE(l_request.high_watermark,   -1)::offset_with_minus_one_t,
                NULL,
                l_request.error
            )::find_batches_response_v1;
            CONTINUE;
        END IF;

        l_partition_bytes       := 0;
        l_partition_batch_count := 0;
        l_partition_batches     := '{}'::batch_info_v1[];

        IF l_request.starting_offset < l_request.high_watermark
            AND (l_global_bytes = 0
                 OR (l_global_bytes < fetch_max_bytes AND l_request.max_partition_fetch_bytes > 0))
        THEN
            -- Stream batches in covering-index order and stop at the first budget crossing (see V27).
            FOR l_batch IN
                SELECT b.*, f.object_key
                FROM batches b
                    JOIN files f ON b.file_id = f.file_id
                WHERE b.topic_id = l_request.topic_id
                    AND b.partition = l_request.partition
                    AND b.last_offset >= l_request.starting_offset
                    AND b.base_offset < l_request.high_watermark
                ORDER BY b.last_offset
            LOOP
                -- Allow the first batch anywhere in this request even if it exceeds the byte limits.
                -- After that, admit rows only while both budgets allow. Partitions past the budget
                -- return an empty list so the caller rotates them first on the next round.
                IF l_global_bytes = 0
                    OR (l_partition_bytes < l_request.max_partition_fetch_bytes
                        AND l_global_bytes < fetch_max_bytes)
                THEN
                    l_partition_batches := l_partition_batches || (
                        l_batch.batch_id,
                        l_batch.object_key,
                        (
                            l_batch.magic, l_batch.topic_id, l_request.topic_name, l_batch.partition,
                            l_batch.byte_offset, l_batch.byte_size, l_batch.base_offset, l_batch.last_offset,
                            l_batch.log_append_timestamp, l_batch.batch_max_timestamp, l_batch.timestamp_type
                        )::batch_metadata_v1
                    )::batch_info_v1;

                    l_partition_bytes := l_partition_bytes + l_batch.byte_size;
                    l_global_bytes := l_global_bytes + l_batch.byte_size;
                    l_partition_batch_count := l_partition_batch_count + 1;

                    EXIT WHEN max_batches_per_partition > 0
                         AND l_partition_batch_count >= max_batches_per_partition;
                ELSE
                    EXIT;
                END IF;
            END LOOP;
        END IF;

        RETURN NEXT (
            l_request.topic_id,
            l_request.partition,
            COALESCE(l_request.log_start_offset, -1)::offset_with_minus_one_t,
            COALESCE(l_request.high_watermark,   -1)::offset_with_minus_one_t,
            l_partition_batches,
            NULL
        )::find_batches_response_v1;
    END LOOP;
END;
$$;
