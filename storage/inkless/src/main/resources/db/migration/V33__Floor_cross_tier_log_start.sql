-- Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/

-- Never store a cross-tier log start below the current EARLIEST, which falls back to the WAL log start until the
-- first cross-tier value arrives. A DeleteRecords below the log start would otherwise move EARLIEST below the
-- first stored batch.
CREATE OR REPLACE FUNCTION advance_cross_tier_log_start_v1(
    arg_requests advance_cross_tier_log_start_request_v1[]
)
RETURNS SETOF advance_cross_tier_log_start_response_v1 LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    l_request RECORD;
    l_log logs%ROWTYPE;
BEGIN
    FOR l_request IN
        SELECT *
        FROM unnest(arg_requests)
        ORDER BY topic_id, partition  -- fixed lock order prevents deadlocks
    LOOP
        SELECT *
        FROM logs
        WHERE topic_id = l_request.topic_id
            AND partition = l_request.partition
            AND deleted_at IS NULL
        INTO l_log
        FOR UPDATE;

        IF NOT FOUND THEN
            RETURN NEXT (l_request.topic_id, l_request.partition, 'unknown_topic_or_partition', NULL)::advance_cross_tier_log_start_response_v1;
            CONTINUE;
        END IF;

        IF l_log.remote_log_start_offset IS NULL THEN
            l_log.remote_log_start_offset = GREATEST(l_request.remote_log_start_offset, l_log.log_start_offset);
            UPDATE logs
            SET remote_log_start_offset = l_log.remote_log_start_offset
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition;
        ELSIF l_request.remote_log_start_offset > l_log.remote_log_start_offset THEN
            UPDATE logs
            SET remote_log_start_offset = l_request.remote_log_start_offset
            WHERE topic_id = l_request.topic_id
                AND partition = l_request.partition;
            l_log.remote_log_start_offset = l_request.remote_log_start_offset;
        END IF;

        RETURN NEXT (
            l_request.topic_id,
            l_request.partition,
            NULL::advance_cross_tier_log_start_response_error_v1,
            l_log.remote_log_start_offset
        )::advance_cross_tier_log_start_response_v1;
    END LOOP;
END;
$$
;
