/*
 * Inkless
 * Copyright (C) 2024 - 2025 Aiven OY
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package io.aiven.inkless.config;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.utils.internals.ChildFirstClassLoader;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.aiven.inkless.common.config.validators.Subclass;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.InMemoryControlPlane;
import io.aiven.inkless.storage_backend.common.ClassLoaderAwareStorageBackend;
import io.aiven.inkless.storage_backend.common.StorageBackend;
import io.aiven.inkless.storage_backend.in_memory.InMemoryStorage;

public class InklessConfig extends AbstractConfig {
    public static final String PREFIX = "inkless.";

    public static final String CONTROL_PLANE_PREFIX = "control.plane.";

    public static final String CONTROL_PLANE_CLASS_CONFIG = CONTROL_PLANE_PREFIX + "class";
    private static final String CONTROL_PLANE_CLASS_DOC = "The control plane implementation class";
    private static final String CONTROL_PLANE_CLASS_DEFAULT = InMemoryControlPlane.class.getCanonicalName();

    public static final String OBJECT_KEY_PREFIX_CONFIG = "object.key.prefix";
    private static final String OBJECT_KEY_PREFIX_DOC = "The object storage key prefix. It cannot start of finish with a slash.";

    public static final String OBJECT_KEY_LOG_PREFIX_MASKED_CONFIG = "object.key.log.prefix.masked";
    private static final String OBJECT_KEY_LOG_PREFIX_MASKED_DOC = "Whether to log full object key path, or mask the prefix.";

    public static final String PRODUCE_PREFIX = "produce.";

    public static final String PRODUCE_COMMIT_INTERVAL_MS_CONFIG = PRODUCE_PREFIX + "commit.interval.ms";
    private static final String PRODUCE_COMMIT_INTERVAL_MS_DOC = "The interval with which produced data are committed.";
    private static final int PRODUCE_COMMIT_INTERVAL_MS_DEFAULT = 250;

    public static final String PRODUCE_BUFFER_MAX_BYTES_CONFIG = PRODUCE_PREFIX + "buffer.max.bytes";
    private static final String PRODUCE_BUFFER_MAX_BYTES_DOC = "The max size of the buffer to accumulate produce requests. "
        + "This is a best effort limit that cannot always be strictly enforced.";
    private static final int PRODUCE_BUFFER_MAX_BYTES_DEFAULT = 8 * 1024 * 1024;  // 8 MiB

    public static final String PRODUCE_MAX_UPLOAD_ATTEMPTS_CONFIG = PRODUCE_PREFIX + "max.upload.attempts";
    private static final String PRODUCE_MAX_UPLOAD_ATTEMPTS_DOC = "The max number of attempts to upload a file to the object storage.";
    private static final int PRODUCE_MAX_UPLOAD_ATTEMPTS_DEFAULT = 3;

    public static final String PRODUCE_UPLOAD_BACKOFF_MS_CONFIG = PRODUCE_PREFIX + "upload.backoff.ms";
    private static final String PRODUCE_UPLOAD_BACKOFF_MS_DOC = "The number of millisecond to back off for before the next upload attempt.";
    private static final int PRODUCE_UPLOAD_BACKOFF_MS_DEFAULT = 10;

    public static final String STORAGE_PREFIX = "storage.";
    public static final String STORAGE_ROLE_FETCH = "fetch";
    public static final String STORAGE_ROLE_PRODUCE = "produce";
    public static final String STORAGE_ROLE_BACKGROUND = "background";
    // S3 DeleteObjects requests hold up to 1000 keys and consolidation cold reads are large.
    // The background role needs longer S3 and GCS timeouts than the produce and fetch paths.
    // A group applies only if no layer sets any of its keys. The S3 attempt timeout must not exceed the call timeout.
    private static final Map<String, List<Map<String, String>>> STORAGE_ROLE_DEFAULTS = Map.of(
        STORAGE_ROLE_BACKGROUND, List.of(
            Map.of("s3.api.call.timeout", "30000", "s3.api.call.attempt.timeout", "10000"),
            Map.of("gcs.read.timeout", "10000")
        )
    );

    public static final String STORAGE_BACKEND_CLASS_CONFIG = STORAGE_PREFIX + "backend.class";
    private static final String STORAGE_BACKEND_CLASS_DOC = "The storage backend implementation class";
    private static final String STORAGE_BACKEND_CLASS_DEFAULT = InMemoryStorage.class.getCanonicalName();

    public static final String STORAGE_BACKEND_CLASS_PATH_CONFIG = STORAGE_PREFIX + "backend.class.path";
    private static final String STORAGE_BACKEND_CLASS_PATH_DOC =
        "Classpath for loading the storage backend in an isolated child-first classloader. "
            + "Supports path-separator-delimited entries and trailing '/*' wildcards. "
            + "When unset, Inkless checks the broker classpath first and falls back to the "
            + "bundled storage backend plugin directory.";

    private static final String BUNDLED_STORAGE_BACKENDS_DIR = "inkless-storage-backends";
    private static final Map<String, String> BUNDLED_BACKEND_DIRS = Map.of(
        "io.aiven.inkless.storage_backend.s3.", "s3",
        "io.aiven.inkless.storage_backend.gcs.", "gcs",
        "io.aiven.inkless.storage_backend.azure.", "azure"
    );

    public static final String CONSUME_PREFIX = "consume.";

    public static final String CONSUME_CACHE_BLOCK_BYTES_CONFIG = CONSUME_PREFIX + "cache.block.bytes";
    private static final String CONSUME_CACHE_BLOCK_BYTES_DOC = "The number of bytes to fetch as a single block from object storage when serving fetch requests.";
    private static final int CONSUME_CACHE_BLOCK_BYTES_DEFAULT = 16 * 1024 * 1024;  // 16 MiB

    public static final String CONSUME_CACHE_MAX_COUNT_CONFIG = CONSUME_PREFIX + "cache.max.count";
    private static final String CONSUME_CACHE_MAX_COUNT_DOC = "The maximum number of objects to cache in memory.";
    private static final int CONSUME_CACHE_MAX_COUNT_DEFAULT = 1000;

    public static final String CONSUME_CACHE_MAX_BYTES_CONFIG = CONSUME_PREFIX + "cache.max.bytes";
    private static final String CONSUME_CACHE_MAX_BYTES_DOC = "Best-effort limit on cached data based on the sum of cached payload byte lengths. " +
        "When set to a value greater than 0, byte-based eviction is used instead of count-based (" + CONSUME_CACHE_MAX_COUNT_CONFIG + "). " +
        "Set to 0 (default) to use count-based eviction.";
    private static final long CONSUME_CACHE_MAX_BYTES_DEFAULT = 0;

    public static final String CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG = CONSUME_PREFIX + "cache.expiration.lifespan.sec";
    private static final String CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_DOC = "The lifespan in seconds of a cache entry before it will be removed from all storages.";
    private static final int CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_DEFAULT = 60; // Defaults to 1 minute

    public static final String CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_CONFIG = CONSUME_PREFIX + "cache.expiration.max.idle.sec";
    private static final String CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_DOC = "The maximum idle time in seconds before a cache entry will be removed from all storages. " +
        "-1 means disabled, and entries will not be removed based on idle time.";
    private static final int CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_DEFAULT = -1; // Disabled by default

    public static final String CONSUME_BATCH_COORDINATE_CACHE_ENABLED_CONFIG = CONSUME_PREFIX + "batch.coordinate.cache.enabled";
    public static final String CONSUME_BATCH_COORDINATE_CACHE_ENABLED_DOC = "If true, the Batch Coordinate cache is enabled.";
    private static final boolean CONSUME_BATCH_COORDINATE_CACHE_ENABLED_DEFAULT = true;

    public static final String CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_CONFIG = CONSUME_PREFIX + "batch.coordinate.cache.ttl.ms";
    public static final String CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_DOC = "Time to live in milliseconds for an entry in the Batch Coordinate cache. " +
        "The time to live must be <= half of the value of file.cleaner.retention.period.ms.";
    private static final int CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_DEFAULT = 5000;

    public static final String CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_CONFIG = CONSUME_PREFIX + "cross.tier.log.start.cache.enabled";
    public static final String CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_DOC = "If true, the cross-tier log start offset cache is enabled. " +
        "It caches the EARLIEST offset of consolidating diskless topics to avoid querying the control plane on every request.";
    private static final boolean CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_DEFAULT = true;

    public static final String CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_CONFIG = CONSUME_PREFIX + "cross.tier.log.start.cache.ttl.ms";
    public static final String CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_DOC = "Time to live in milliseconds for an entry in the cross-tier log start offset cache. " +
        "A stale entry can only ever be too low (the safe direction), so this only bounds how quickly a retention advance becomes visible from non-leader brokers.";
    private static final int CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_DEFAULT = 10000;

    public static final String RETENTION_ENFORCEMENT_INTERVAL_MS_CONFIG = "retention.enforcement.interval.ms";
    private static final String RETENTION_ENFORCEMENT_INTERVAL_MS_DOC = "The interval with which to enforce retention policies on a partition. " +
        "This interval is approximate, because each scheduling event is randomized. " +
        "The retention enforcement mechanism also takes into account the total number of brokers in the cluster: " +
        "the more brokers, the less frequently each one of them enforces retention policy. " +
        "Together with retention.enforcement.max.batches.per.request, this bounds the sustained deletion " +
        "capacity per partition, which must exceed the partition's batch creation rate or retention falls behind.";
    private static final int RETENTION_ENFORCEMENT_INTERVAL_MS_DEFAULT = 60 * 1000;  // 1 minute

    public static final String CONSOLIDATION_CLEANUP_INTERVAL_MS_CONFIG = "consolidation.cleanup.interval.ms";
    private static final String CONSOLIDATION_CLEANUP_INTERVAL_MS_DOC = "The interval with which to run consolidated diskless WAL pruning on each broker. "
        + "The default is 1 minute, which matches retention.enforcement.interval.ms and sustains the default consolidation cleanup rate with a 2000-batch cap.";
    private static final int CONSOLIDATION_CLEANUP_INTERVAL_MS_DEFAULT = 60 * 1000;

    public static final String CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_CONFIG = "consolidation.cleanup.max.batches.per.request";
    private static final String CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_DOC = "The maximum number of batches to delete per partition during one consolidation cleanup request. "
        + "A value of 0 means no cap and deletes all eligible batches in one request. A positive value bounds the delete to that many batches per pass, "
        + "so a deep backlog drains over successive cleanup cycles instead of one unbounded request. It should exceed the per-interval batch creation rate: "
        + "capacity is this value per consolidation.cleanup.interval.ms. With the defaults, this sustains up to 33 batches/s per partition, "
        + "and a 1,000,000-batch backlog drains in about 8 hours. A higher batch-row rate needs a proportionally higher value here "
        + "or a shorter consolidation.cleanup.interval.ms.";
    private static final int CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_DEFAULT = 2000;

    public static final String PARTITION_RATE_WINDOW_MS_CONFIG = "partition.rate.window.ms";
    private static final String PARTITION_RATE_WINDOW_MS_DOC = "The interval with which the broker snapshots the client bytes in and bytes out "
        + "rate of each partition for the PartitionBytesInRate and PartitionBytesOutRate metrics. "
        + "A partition with no client traffic during the interval is idle. "
        + "A longer interval smooths sporadic traffic but delays changes in the metrics.";
    private static final int PARTITION_RATE_WINDOW_MS_DEFAULT = 60 * 1000;  // 1 minute

    public static final String FILE_CLEANER_INTERVAL_MS_CONFIG = "file.cleaner.interval.ms";
    private static final String FILE_CLEANER_INTERVAL_MS_DOC = "The interval with which to clean up files marked for deletion. "
        + "Together with file.cleaner.max.files.per.cycle, this interval sets the rate at which "
        + "files marked for deletion drain.";
    private static final int FILE_CLEANER_INTERVAL_MS_DEFAULT = 2 * 60 * 1000;  // 2 minutes

    public static final String CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_CONFIG = "cross.tier.log.start.report.interval.ms";
    private static final String CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_DOC = "The interval with which the broker flushes " +
        "buffered cross-tier (remote) log start offset reports of consolidating diskless partitions to the control plane. " +
        "The leader's RemoteLogManager reports the offset synchronously before it deletes expired remote segments, " +
        "so this interval doesn't affect that report. It only applies to reports buffered through " +
        "CrossTierLogStartReporter.enqueue, which the broker doesn't call in production.";
    private static final int CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_DEFAULT = 1000;

    public static final String FILE_CLEANER_RETENTION_PERIOD_MS_CONFIG = "file.cleaner.retention.period.ms";
    private static final String FILE_CLEANER_RETENTION_PERIOD_MS_DOC = "The retention period for files marked for deletion.";
    private static final int FILE_CLEANER_RETENTION_PERIOD_MS_DEFAULT = 60 * 1000;  // 1 minute

    public static final String FILE_CLEANER_MAX_FILES_PER_CYCLE_CONFIG = "file.cleaner.max.files.per.cycle";
    private static final String FILE_CLEANER_MAX_FILES_PER_CYCLE_DOC = "The maximum number of files a single " +
        "file cleaning cycle may delete, per broker. Bounds both the control-plane query and the " +
        "object-storage delete volume, so it also paces deletes: the per-broker delete rate is at most this " +
        "value divided by file.cleaner.interval.ms, and every broker runs its own cleaner. Keep it above the " +
        "number of files that can be marked between two cycles, otherwise the backlog grows; 0 means " +
        "unbounded.";
    private static final int FILE_CLEANER_MAX_FILES_PER_CYCLE_DEFAULT = 20_000;

    public static final String TOPIC_PURGER_INTERVAL_MS_CONFIG = "topic.purger.interval.ms";
    private static final String TOPIC_PURGER_INTERVAL_MS_DOC = "The interval with which to drain batches from "
        + "soft-deleted diskless logs. DELETE_TOPICS returns after the controller stamps the logs. This "
        + "interval and topic.purger.max.batches.per.cycle set how fast brokers reclaim those rows. Every "
        + "broker runs its own purger.";
    private static final int TOPIC_PURGER_INTERVAL_MS_DEFAULT = 60 * 1000;  // 1 minute

    public static final String TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_CONFIG = "topic.purger.max.batches.per.cycle";
    private static final String TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_DOC = "The maximum number of batches a single "
        + "topic purge cycle may delete, per broker. The same bound applies to empty soft-deleted logs dropped "
        + "in that cycle. The per-broker drain rate is at most this value divided by "
        + "topic.purger.interval.ms, and every broker runs its own purger. With the defaults that is 20000 "
        + "batches per broker per minute. A deleted topic's objects stay until the purger marks the files and "
        + "FileCleaner passes file.cleaner.retention.period.ms. Each cycle is one transaction. 0 drains every "
        + "remaining batch in that transaction and holds back autovacuum on the control-plane database until "
        + "it commits. Use 0 only in tests or a maintenance window.";
    private static final int TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_DEFAULT = 20_000;


    public static final String PRODUCE_UPLOAD_THREAD_POOL_SIZE_CONFIG = "produce.upload.thread.pool.size";
    private static final String PRODUCE_UPLOAD_THREAD_POOL_SIZE_DOC = "Thread pool size to concurrently upload files to remote storage";
    // Given that S3 upload is ~400ms P99, and commits to PG are ~50ms P99, defaulting to 8
    // to avoid starting an upload if 8 commits are executing sequentially
    private static final int PRODUCE_UPLOAD_THREAD_POOL_SIZE_DEFAULT = 8;

    public static final String PRODUCE_COMMIT_BACKLOG_MAX_FILES_CONFIG = "produce.commit.backlog.max.files";
    private static final String PRODUCE_COMMIT_BACKLOG_MAX_FILES_DOC = "The maximum number of uploaded files that " +
        "may wait for their commit to the control plane, per broker. Once the backlog reaches it, the broker refuses " +
        "new diskless produce requests with NOT_ENOUGH_REPLICAS until a commit finishes, and it never writes a " +
        "refused request. Commits run on one thread, so a healthy broker keeps only a file or two waiting, and reaching the " +
        "limit means the control plane has stopped completing commits. 0 disables the limit.";
    private static final int PRODUCE_COMMIT_BACKLOG_MAX_FILES_DEFAULT = 16;

    public static final String FETCH_DATA_THREAD_POOL_SIZE_CONFIG = "fetch.data.thread.pool.size";
    public static final String FETCH_DATA_THREAD_POOL_SIZE_DOC = "Thread pool size to concurrently fetch data files from remote storage";
    private static final int FETCH_DATA_THREAD_POOL_SIZE_DEFAULT = 32;

    public static final String FETCH_METADATA_THREAD_POOL_SIZE_CONFIG = "fetch.metadata.thread.pool.size";
    public static final String FETCH_METADATA_THREAD_POOL_SIZE_DOC = "Thread pool size to concurrently fetch metadata from batch coordinator. "
        + "Note: This executor is shared between hot and cold path requests. The hot/cold path separation "
        + "only applies to data fetching (after metadata is retrieved). A burst of lagging consumer requests "
        + "can still compete with recent consumer requests at the metadata layer. For workloads with significant "
        + "lagging consumer traffic, consider increasing this value proportionally to the combined "
        + "fetch.data.thread.pool.size + fetch.lagging.consumer.thread.pool.size to prevent metadata fetching "
        + "from becoming a bottleneck in mixed hot/cold workloads.";
    private static final int FETCH_METADATA_THREAD_POOL_SIZE_DEFAULT = 8;

    public static final String FETCH_OFFSET_THREAD_POOL_SIZE_CONFIG = "fetch.offset.thread.pool.size";
    public static final String FETCH_OFFSET_THREAD_POOL_SIZE_DOC = "Thread pool size to concurrently resolve ListOffsets requests "
        + "against the batch coordinator. The queue capacity is thread.pool.size * 100; a ListOffsets request that "
        + "arrives when the queue is full fails immediately with a retriable REQUEST_TIMED_OUT error.";
    private static final int FETCH_OFFSET_THREAD_POOL_SIZE_DEFAULT = 8;

    public static final String FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_CONFIG = "fetch.lagging.consumer.thread.pool.size";
    public static final String FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_DOC = "Thread pool size for lagging consumer fetch requests (consumers reading old data). "
        + "Set to 0 to disable the lagging consumer feature (all requests will use the recent data path). "
        + "The default value of 16 is designed as approximately half of the default fetch.data.thread.pool.size (32), "
        + "providing sufficient capacity for typical cold storage access patterns while leaving headroom for the hot path. "
        + "The queue capacity is automatically set to thread.pool.size * 100, providing burst buffering "
        + "(for example, 16 threads = 1600 queue capacity); the drain time depends on storage latency and load. "
        + "Tune based on lagging consumer SLA and expected load patterns.";
    // Default 16: Designed as half of default fetch.data.thread.pool.size (32), sufficient for typical
    // cold storage access patterns while leaving headroom for hot path. Tune based on lagging consumer SLA.
    private static final int FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_DEFAULT = 16;

    public static final String FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG = "fetch.lagging.consumer.threshold.ms";
    public static final String FETCH_LAGGING_CONSUMER_THRESHOLD_MS_DOC = "The time threshold in milliseconds to distinguish between recent and lagging consumers. "
        + "Fetch requests for data strictly older than this threshold (dataAge > threshold, based on batch timestamp) will use the lagging consumer path. "
        + "Set to -1 to use the default heuristic: the cache expiration lifespan. "
        + "This provides a grace period ensuring data remains in cache before being considered 'lagging', "
        + "accounting for cache warm-up and typical consumer lag variations. "
        + "Must be >= cache expiration lifespan (see " + CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG + "). "
        + "This is a startup-only configuration (no dynamic reconfiguration support). "
        + "Both threshold and cache lifespan must be set together at startup to maintain the constraint.";
    /**
     * Default value for {@link #FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG}.
     * A value of -1 means "auto-detect from cache TTL" - the {@link #fetchLaggingConsumerThresholdMs()} method
     * will automatically use the cache expiration lifespan as the effective threshold.
     */
    private static final int FETCH_LAGGING_CONSUMER_THRESHOLD_MS_DEFAULT = -1;

    public static final String FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_CONFIG = "fetch.lagging.consumer.request.rate.limit";
    public static final String FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_DOC = "Maximum object storage GET requests per second for lagging consumer data fetches. "
        + "A value of 0 disables the limit; the lagging consumer thread pool (fetch.lagging.consumer.thread.pool.size) "
        + "then governs the steady-state GET rate at pool size divided by GET latency. "
        + "Set a positive value to bound the sustained request rate independent of storage latency, for example to cap object storage request cost. "
        + "The limiter is a token bucket sized to this value, so an idle bucket allows an initial one-second burst up to it before settling to the sustained rate. "
        + "Note: when a positive limit is set, hedge requests triggered by slow fetches, if enabled, are exempt from it, so the effective GET rate can reach up to 2x the configured value.";
    private static final int FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_DEFAULT = 0;

    public static final String FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG =
        "fetch.lagging.consumer.max.objects.per.fetch";
    public static final String FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_DOC =
        "Maximum number of distinct cold storage objects admitted per lagging consumer fetch request. "
            + "Set to -1 (default) to size automatically as min(fetch.lagging.consumer.thread.pool.size * 16, "
            + "queueCapacity / 2), further bounded by fetch.lagging.consumer.request.rate.limit when that limit "
            + "is positive (keeping each fetch within roughly one second of rate-limited GETs). "
            + "Set a positive integer (>= 1) to override the static cap explicitly without resizing the lagging "
            + "thread pool (still bounded by half the queue capacity and live remaining queue headroom). "
            + "Consolidation fetches and hot-path objects are exempt. Value 0 is invalid.";
    public static final int FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_DEFAULT = -1;

    public static final String FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG = "fetch.hedge.ttfb.threshold.ms";
    public static final String FETCH_HEDGE_TTFB_THRESHOLD_MS_DOC = "Time-to-first-byte threshold in milliseconds to trigger a hedge request. "
        + "When a storage fetch has not received its first byte within this threshold, a competing hedge request is submitted. "
        + "This catches stuck connections early, before the total-time threshold. "
        + "Set to 0 to disable TTFB-based hedging. "
        + "When both hedging thresholds are enabled, fetch.hedge.total.time.threshold.ms must be strictly greater than this value.";
    private static final long FETCH_HEDGE_TTFB_THRESHOLD_MS_DEFAULT = 0;

    public static final String FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG = "fetch.hedge.total.time.threshold.ms";
    public static final String FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_DOC = "Total time threshold in milliseconds to trigger a hedge request. "
        + "When a storage fetch has not completed within this threshold, a competing hedge request is submitted. "
        + "The first request to complete wins; the other continues in the background and its result is ignored. "
        + "Set to 0 to disable total-time-based hedging. "
        + "When both hedging thresholds are enabled, this value must be strictly greater than "
        + FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG + ". "
        + "Capacity impact: hedges submit to the same executor as primaries (fetch.data.thread.pool.size for hot path, "
        + "fetch.lagging.consumer.thread.pool.size for cold path). "
        + "Normal case: only tail-latency requests (exceeding threshold) trigger hedges -- typically <5% of traffic. "
        + "Worst case: if all in-flight requests exceed the threshold, effective storage GET rate doubles "
        + "(one primary + one hedge per request), bounded by executor thread pool + queue capacity. "
        + "Monitor HedgeRequestRate to detect excessive hedging. If hedge rate is too high, increase this threshold.";
    private static final long FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_DEFAULT = 0;

    public static final String FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_CONFIG = "fetch.find.batches.max.per.partition";
    public static final String FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_DOC = "The maximum number of batches to find per partition when processing a fetch request. "
        + "A value of 0 removes the cap and returns all eligible batches per partition. "
        + "This is a per-partition batch count, not a byte size. fetch.max.bytes and the consumer's max.partition.fetch.bytes "
        + "are the byte budgets for a fetch, so this cap bounds the control-plane batch scan and the object GET fan-out "
        + "when batches are small. The default of 1024 covers a full partition response (about 16 MiB at 16 KiB batches) while "
        + "capping the scan on deep partitions of many small batches; a deeper backlog drains over successive fetches. "
        + "Consolidation has separate settings under diskless.consolidation.";
    private static final int FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_DEFAULT = 1024;

    public static final String RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_CONFIG = "retention.enforcement.max.batches.per.request";
    public static final String RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_DOC = "The maximum number of batches to delete per partition when enforcing retention. "
        + "A value of 0 means all eligible batches are deleted in one request, which makes the retention boundary "
        + "scan proportional to the partition depth and can impact control-plane performance on very deep "
        + "partitions. A positive value bounds both the boundary scan and the delete to that many batches per pass, "
        + "so a deep backlog drains over successive enforcement cycles instead of one unbounded request. "
        + "It should exceed the per-interval batch creation rate: capacity is this value per "
        + "retention.enforcement.interval.ms. Together, the defaults sustain up to 33 batches/s per "
        + "partition; a higher batch-row rate needs a proportionally higher value here or a shorter "
        + "retention.enforcement.interval.ms.";
    private static final int RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_DEFAULT = 2000;

    public static final String CLIENT_AZ_LISTENER_MAP_CONFIG = "client.az.listener.map";
    private static final String CLIENT_AZ_LISTENER_MAP_DOC = "Cluster-wide mapping from AZ-specific listener aliases to physical "
        + "availability zone (rack) IDs, used for listener-based AZ routing of diskless topic metadata. "
        + "Format is a comma-separated list of LISTENER=az pairs, for example "
        + "SASL_SSL_US_EAST_1_AZ_1=use1-az1,SASL_SSL_US_EAST_1_AZ_2=use1-az2. "
        + "Every broker should use the same mapping. Listener names are matched case-insensitively "
        + "(normalized to upper case). Defaults to empty (feature disabled).";

    public static ConfigDef configDef() {
        final ConfigDef configDef = new ConfigDef();

        configDef.define(
            CONTROL_PLANE_CLASS_CONFIG,
            ConfigDef.Type.CLASS,
            CONTROL_PLANE_CLASS_DEFAULT,
            new Subclass(ControlPlane.class),
            ConfigDef.Importance.HIGH,
            CONTROL_PLANE_CLASS_DOC
        );

        configDef.define(
            OBJECT_KEY_PREFIX_CONFIG,
            ConfigDef.Type.STRING,
            "",
            new ConfigDef.NonNullValidator(),
            ConfigDef.Importance.MEDIUM,
            OBJECT_KEY_PREFIX_DOC
        );
        configDef.define(
            OBJECT_KEY_LOG_PREFIX_MASKED_CONFIG,
            ConfigDef.Type.BOOLEAN,
            false,
            ConfigDef.Importance.LOW,
            OBJECT_KEY_LOG_PREFIX_MASKED_DOC
        );

        configDef.define(
            PRODUCE_COMMIT_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_COMMIT_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.HIGH,
            PRODUCE_COMMIT_INTERVAL_MS_DOC
        );

        configDef.define(
            PRODUCE_BUFFER_MAX_BYTES_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_BUFFER_MAX_BYTES_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.HIGH,
            PRODUCE_BUFFER_MAX_BYTES_DOC
        );

        configDef.define(
            PRODUCE_MAX_UPLOAD_ATTEMPTS_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_MAX_UPLOAD_ATTEMPTS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.MEDIUM,
            PRODUCE_MAX_UPLOAD_ATTEMPTS_DOC
        );

        configDef.define(
            PRODUCE_UPLOAD_BACKOFF_MS_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_UPLOAD_BACKOFF_MS_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.MEDIUM,
            PRODUCE_UPLOAD_BACKOFF_MS_DOC
        );

        configDef.define(
            STORAGE_BACKEND_CLASS_CONFIG,
            ConfigDef.Type.STRING,
            STORAGE_BACKEND_CLASS_DEFAULT,
            new ConfigDef.NonEmptyString(),
            ConfigDef.Importance.HIGH,
            STORAGE_BACKEND_CLASS_DOC
        );

        configDef.define(
            STORAGE_BACKEND_CLASS_PATH_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.LOW,
            STORAGE_BACKEND_CLASS_PATH_DOC
        );

        configDef.define(
                CONSUME_CACHE_BLOCK_BYTES_CONFIG,
                ConfigDef.Type.INT,
                CONSUME_CACHE_BLOCK_BYTES_DEFAULT,
                ConfigDef.Importance.LOW,
                CONSUME_CACHE_BLOCK_BYTES_DOC
        );

        configDef.define(
            RETENTION_ENFORCEMENT_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            RETENTION_ENFORCEMENT_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            RETENTION_ENFORCEMENT_INTERVAL_MS_DOC
        );

        configDef.define(
            CONSOLIDATION_CLEANUP_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            CONSOLIDATION_CLEANUP_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            CONSOLIDATION_CLEANUP_INTERVAL_MS_DOC
        );

        configDef.define(
            CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_CONFIG,
            ConfigDef.Type.INT,
            CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_DOC
        );

        configDef.define(
            PARTITION_RATE_WINDOW_MS_CONFIG,
            ConfigDef.Type.INT,
            PARTITION_RATE_WINDOW_MS_DEFAULT,
            ConfigDef.Range.atLeast(1000),
            ConfigDef.Importance.LOW,
            PARTITION_RATE_WINDOW_MS_DOC
        );

        configDef.define(
            FILE_CLEANER_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            FILE_CLEANER_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            FILE_CLEANER_INTERVAL_MS_DOC
        );

        configDef.define(
            FILE_CLEANER_RETENTION_PERIOD_MS_CONFIG,
            ConfigDef.Type.INT,
            FILE_CLEANER_RETENTION_PERIOD_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            FILE_CLEANER_RETENTION_PERIOD_MS_DOC
        );

        configDef.define(
            FILE_CLEANER_MAX_FILES_PER_CYCLE_CONFIG,
            ConfigDef.Type.INT,
            FILE_CLEANER_MAX_FILES_PER_CYCLE_DEFAULT,
            ConfigDef.Range.atLeast(0),  // 0 = unbounded
            ConfigDef.Importance.LOW,
            FILE_CLEANER_MAX_FILES_PER_CYCLE_DOC
        );

        configDef.define(
            TOPIC_PURGER_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            TOPIC_PURGER_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            TOPIC_PURGER_INTERVAL_MS_DOC
        );

        configDef.define(
            TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_CONFIG,
            ConfigDef.Type.INT,
            TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_DEFAULT,
            ConfigDef.Range.atLeast(0),  // 0 = unbounded
            ConfigDef.Importance.LOW,
            TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_DOC
        );

        configDef.define(
            CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_CONFIG,
            ConfigDef.Type.INT,
            CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_DOC
        );

        configDef.define(
            CONSUME_CACHE_MAX_COUNT_CONFIG,
            ConfigDef.Type.LONG,
            CONSUME_CACHE_MAX_COUNT_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            CONSUME_CACHE_MAX_COUNT_DOC
        );
        configDef.define(
            CONSUME_CACHE_MAX_BYTES_CONFIG,
            ConfigDef.Type.LONG,
            CONSUME_CACHE_MAX_BYTES_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            CONSUME_CACHE_MAX_BYTES_DOC
        );
        configDef.define(
            CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG,
            ConfigDef.Type.INT,
            CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_DEFAULT,
            ConfigDef.Range.atLeast(10), // As it checks every 5 seconds, and the object lock timeout is 10 secs.
            ConfigDef.Importance.LOW,
            CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_DOC
        );
        configDef.define(
            CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_CONFIG,
            ConfigDef.Type.INT,
            CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_DEFAULT,
            ConfigDef.Range.atLeast(-1),
            ConfigDef.Importance.LOW,
            CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_DOC
        );
        configDef.define(
            PRODUCE_UPLOAD_THREAD_POOL_SIZE_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_UPLOAD_THREAD_POOL_SIZE_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            PRODUCE_UPLOAD_THREAD_POOL_SIZE_DOC
        );
        configDef.define(
            PRODUCE_COMMIT_BACKLOG_MAX_FILES_CONFIG,
            ConfigDef.Type.INT,
            PRODUCE_COMMIT_BACKLOG_MAX_FILES_DEFAULT,
            ConfigDef.Range.atLeast(0),  // 0 = no limit
            ConfigDef.Importance.LOW,
            PRODUCE_COMMIT_BACKLOG_MAX_FILES_DOC
        );
        configDef.define(
            FETCH_DATA_THREAD_POOL_SIZE_CONFIG,
            ConfigDef.Type.INT,
            FETCH_DATA_THREAD_POOL_SIZE_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            FETCH_DATA_THREAD_POOL_SIZE_DOC
        );
        configDef.define(
            FETCH_METADATA_THREAD_POOL_SIZE_CONFIG,
            ConfigDef.Type.INT,
            FETCH_METADATA_THREAD_POOL_SIZE_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            FETCH_METADATA_THREAD_POOL_SIZE_DOC
        );
        configDef.define(
            FETCH_OFFSET_THREAD_POOL_SIZE_CONFIG,
            ConfigDef.Type.INT,
            FETCH_OFFSET_THREAD_POOL_SIZE_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            FETCH_OFFSET_THREAD_POOL_SIZE_DOC
        );
        configDef.define(
            FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_CONFIG,
            ConfigDef.Type.INT,
            FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_DOC
        );
        configDef.define(
            FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG,
            ConfigDef.Type.LONG,
            FETCH_LAGGING_CONSUMER_THRESHOLD_MS_DEFAULT,
            ConfigDef.Range.atLeast(-1),
            ConfigDef.Importance.MEDIUM,
            FETCH_LAGGING_CONSUMER_THRESHOLD_MS_DOC
        );
        configDef.define(
            FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_CONFIG,
            ConfigDef.Type.INT,
            FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_DEFAULT,
            ConfigDef.Range.between(0, 1_000_000),
            // Safety limit to prevent misconfiguration. This is an opt-in hard cap; even at the
            // ceiling the object storage request cost is bounded and left to the operator to set.
            ConfigDef.Importance.MEDIUM,
            FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_DOC
        );
        configDef.define(
            FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG,
            ConfigDef.Type.INT,
            FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_DEFAULT,
            ConfigDef.Range.atLeast(-1),
            ConfigDef.Importance.LOW,
            FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_DOC
        );
        configDef.define(
            FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG,
            ConfigDef.Type.LONG,
            FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_DOC
        );
        configDef.define(
            FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG,
            ConfigDef.Type.LONG,
            FETCH_HEDGE_TTFB_THRESHOLD_MS_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            FETCH_HEDGE_TTFB_THRESHOLD_MS_DOC
        );
        configDef.define(
            FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_CONFIG,
            ConfigDef.Type.INT,
            FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_DOC
        );
        configDef.define(
            RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_CONFIG,
            ConfigDef.Type.INT,
            RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_DEFAULT,
            ConfigDef.Range.atLeast(0),
            ConfigDef.Importance.LOW,
            RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_DOC
        );
        configDef.define(
            CONSUME_BATCH_COORDINATE_CACHE_ENABLED_CONFIG,
            ConfigDef.Type.BOOLEAN,
            CONSUME_BATCH_COORDINATE_CACHE_ENABLED_DEFAULT,
            ConfigDef.Importance.LOW,
            CONSUME_BATCH_COORDINATE_CACHE_ENABLED_DOC
        );
        configDef.define(
            CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_CONFIG,
            ConfigDef.Type.INT,
            CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_DOC
        );
        configDef.define(
            CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_CONFIG,
            ConfigDef.Type.BOOLEAN,
            CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_DEFAULT,
            ConfigDef.Importance.LOW,
            CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_DOC
        );
        configDef.define(
            CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_CONFIG,
            ConfigDef.Type.INT,
            CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_DEFAULT,
            ConfigDef.Range.atLeast(1),
            ConfigDef.Importance.LOW,
            CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_DOC
        );

        configDef.define(
            CLIENT_AZ_LISTENER_MAP_CONFIG,
            ConfigDef.Type.LIST,
            Collections.emptyList(),
            ConfigDef.Importance.MEDIUM,
            CLIENT_AZ_LISTENER_MAP_DOC
        );

        return configDef;
    }

    private static Map<String, String> parseClientAzListenerMap(final List<String> entries) {
        final Map<String, String> result = new LinkedHashMap<>();
        for (final String entry : entries) {
            final int sep = entry.indexOf('=');
            if (sep < 0) {
                throw new ConfigException(
                    CLIENT_AZ_LISTENER_MAP_CONFIG, entry,
                    "Entry is missing the '=' separator between listener name and AZ.");
            }
            final String listener = entry.substring(0, sep).trim();
            final String az = entry.substring(sep + 1).trim();
            if (listener.isEmpty()) {
                throw new ConfigException(
                    CLIENT_AZ_LISTENER_MAP_CONFIG, entry, "Listener name must not be empty.");
            }
            if (az.isEmpty()) {
                throw new ConfigException(
                    CLIENT_AZ_LISTENER_MAP_CONFIG, entry, "AZ must not be empty.");
            }
            final String normalizedListener = ListenerName.normalised(listener).value();
            if (result.containsKey(normalizedListener)) {
                throw new ConfigException(
                    CLIENT_AZ_LISTENER_MAP_CONFIG, entry,
                    "Duplicate listener name '" + normalizedListener + "' (matching is case-insensitive).");
            }
            result.put(normalizedListener, az);
        }
        return result;
    }

    public InklessConfig(final AbstractConfig config) {
        this(config.originalsWithPrefix(InklessConfig.PREFIX));
    }

    public InklessConfig(final Map<String, ?> props) {
        super(validate(props), props);
    }

    private static ConfigDef validate(final Map<String, ?> props) {
        final ConfigDef configDef = configDef();
        // Parse the properties using ConfigDef directly for validation. This avoids creating a
        // temporary AbstractConfig instance while still leveraging the same parsing and defaulting
        // logic that AbstractConfig would use. Note: We still parse twice (once here, once in super()),
        // but this avoids the overhead of creating an AbstractConfig instance. This is necessary to
        // avoid 'this-escape' warnings in JDK 23+ and ensure super() is the first statement for JDK 17.
        // The performance impact is minimal since config parsing only happens at startup.
        final Map<String, Object> parsedProps = configDef.parse(props);

        final long thresholdMs =
            ((Number) parsedProps.get(FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG)).longValue();
        final int cacheLifespanSec =
            ((Number) parsedProps.get(CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG)).intValue();
        final long lifespanMs = Duration.ofSeconds(cacheLifespanSec).toMillis();

        // Validate threshold is not less than cache lifespan (unless using default heuristic).
        // If threshold < cache lifespan, we'd route requests for potentially cached data to the
        // cold path, defeating the cache and unnecessarily loading the cold path/storage backend.
        //
        // Note: This validation occurs at construction time. These configurations are startup-only
        // and do not support dynamic reconfiguration. Both threshold and cache lifespan must be set
        // together at startup to maintain the constraint that threshold >= cache lifespan.
        //
        // Explicitly reject threshold=0 with a clear error message: While threshold=0 would always fail
        // the cache lifespan validation below (since minimum cache lifespan is 10 seconds = 10000ms),
        // we check it explicitly here to provide a more specific error message that explains why 0 is
        // invalid. With threshold=0, the runtime check (dataAge > threshold) would route almost all cached
        // data (anything with dataAge > 0) to the cold path, defeating the cache. Only data with
        // dataAge == 0 would use the hot path, which is negligible.
        if (thresholdMs == 0) {
            throw new ConfigException(
                FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG,
                thresholdMs,
                "Lagging consumer threshold cannot be 0. Use -1 to auto-detect from cache TTL, or set a value >= cache lifespan ("
                    + lifespanMs + "ms). Threshold=0 would route almost all cached data to the cold path, defeating the cache."
            );
        }
        //
        // Minimum allowed value: threshold == cache lifespan (>=, not >) is valid because:
        // - The runtime check uses dataAge > threshold (strictly greater), so dataAge == threshold uses hot path
        // - Data can still be in cache at exactly TTL seconds old (cache expiration runs periodically)
        // - With threshold == cache lifespan, when dataAge == cache lifespan, data might still be cached
        //   and correctly uses hot path. When dataAge > cache lifespan, data is expired and uses cold path.
        // This ensures we only route data to cold path after it's guaranteed to be expired from cache.
        //
        // Special case: thresholdMs == -1 is explicitly excluded from validation (condition checks != -1)
        // because fetchLaggingConsumerThresholdMs() will automatically use cache lifespan as the effective
        // runtime value, which is always >= cache lifespan by definition. This design allows operators
        // to use -1 as a "use cache TTL" heuristic without needing to know the exact cache lifespan value.
        if (thresholdMs != -1 && thresholdMs < lifespanMs) {
            throw new ConfigException(
                FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG,
                thresholdMs,
                "Lagging consumer threshold (" + thresholdMs + "ms) must be >= cache lifespan ("
                    + lifespanMs + "ms) to avoid routing requests for cached data to the lagging path."
            );
        }

        final int laggingMaxObjectsPerFetch =
            ((Number) parsedProps.get(FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG)).intValue();
        // Reject 0 explicitly so operators don't confuse 0 with "unlimited" (which -1 doesn't mean
        // either: -1 selects automatic sizing and >= 1 sets an explicit object cap).
        if (laggingMaxObjectsPerFetch == 0) {
            throw new ConfigException(
                FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG,
                laggingMaxObjectsPerFetch,
                "Lagging consumer max objects per fetch cannot be 0. Use -1 for automatic sizing or a value >= 1."
            );
        }

        final long hedgeTtfbMs =
            ((Number) parsedProps.get(FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG)).longValue();
        final long hedgeTotalTimeMs =
            ((Number) parsedProps.get(FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG)).longValue();

        // When both hedging triggers are enabled, total-time threshold must be > TTFB threshold.
        // TTFB fires early to catch stuck connections; total-time is a broader safety net.
        // If total-time <= TTFB, the total-time timer would fire first (or simultaneously),
        // making TTFB redundant and defeating the two-tier design.
        if (hedgeTtfbMs > 0 && hedgeTotalTimeMs > 0 && hedgeTotalTimeMs <= hedgeTtfbMs) {
            throw new ConfigException(
                FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG,
                hedgeTotalTimeMs,
                FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG + " (" + hedgeTotalTimeMs + "ms) must be greater than "
                    + FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG + " (" + hedgeTtfbMs + "ms) when both are enabled."
            );
        }

        // Parse the AZ listener map to trigger strict validation at startup.
        // The parsed result is discarded here; the accessor re-parses on demand.
        @SuppressWarnings("unchecked")
        final List<String> azListenerEntries =
            (List<String>) parsedProps.get(CLIENT_AZ_LISTENER_MAP_CONFIG);
        parseClientAzListenerMap(azListenerEntries);

        return configDef;
    }

    @SuppressWarnings("unchecked")
    public Class<ControlPlane> controlPlaneClass() {
        return (Class<ControlPlane>) getClass(CONTROL_PLANE_CLASS_CONFIG);
    }

    public Map<String, Object> controlPlaneConfig() {
        return originalsWithPrefix(CONTROL_PLANE_PREFIX);
    }

    public String objectKeyPrefix() {
        return getString(OBJECT_KEY_PREFIX_CONFIG);
    }

    public boolean objectKeyLogPrefixMasked() {
        return getBoolean(OBJECT_KEY_LOG_PREFIX_MASKED_CONFIG);
    }

    public StorageBackend storage(final Metrics metrics) {
        return storage(metrics, null);
    }

    /**
     * Creates a storage backend configured from {@code storage.*}. Keys under
     * {@code storage.<role>.*} override the shared {@code storage.*} keys for that role only.
     * Such a key is {@code storage.background.s3.api.call.timeout}. A role can also have defaults
     * that apply when neither {@code storage.*} nor {@code storage.<role>.*} sets the key.
     *
     * @param role one of the {@code STORAGE_ROLE_*} names, or null for the shared configuration
     */
    public StorageBackend storage(final Metrics metrics, final String role) {
        final String className = getString(STORAGE_BACKEND_CLASS_CONFIG);
        final String explicitClassPath = getString(STORAGE_BACKEND_CLASS_PATH_CONFIG);
        final Map<String, Object> storageConfigs = buildStorageConfigs(role);

        if (explicitClassPath != null && !explicitClassPath.isBlank()) {
            return createIsolatedStorage(metrics, className, explicitClassPath, storageConfigs);
        }

        final ClassLoader parentLoader = InklessConfig.class.getClassLoader();
        try {
            final StorageBackend storage = instantiateStorage(parentLoader, className, metrics);
            storage.configure(storageConfigs);
            return storage;
        } catch (final ClassNotFoundException e) {
            final String bundledClassPath = resolveBundledBackendClassPath(className);
            if (bundledClassPath != null) {
                return createIsolatedStorage(metrics, className, bundledClassPath, storageConfigs);
            }
            throw new ConfigException(
                STORAGE_BACKEND_CLASS_CONFIG,
                className,
                "Storage backend class not found on broker classpath or bundled plugin directory"
            );
        } catch (final NoSuchMethodException | InvocationTargetException | InstantiationException
                     | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private Map<String, Object> buildStorageConfigs(final String role) {
        final Map<String, Object> explicit = new HashMap<>(originalsWithPrefix(STORAGE_PREFIX));
        if (role != null) {
            explicit.putAll(originalsWithPrefix(STORAGE_PREFIX + role + "."));
        }
        final Map<String, Object> storageConfigs = new HashMap<>();
        if (role != null) {
            for (final Map<String, String> group : STORAGE_ROLE_DEFAULTS.getOrDefault(role, List.of())) {
                if (group.keySet().stream().noneMatch(explicit::containsKey)) {
                    storageConfigs.putAll(group);
                }
            }
        }
        storageConfigs.putAll(explicit);
        return storageConfigs;
    }

    private static StorageBackend createIsolatedStorage(
        final Metrics metrics,
        final String className,
        final String classPath,
        final Map<String, Object> storageConfigs
    ) {
        final ChildFirstClassLoader classLoader =
            new ChildFirstClassLoader(classPath, InklessConfig.class.getClassLoader());
        try {
            final StorageBackend delegate = instantiateStorage(classLoader, className, metrics);
            final ClassLoaderAwareStorageBackend wrapped =
                new ClassLoaderAwareStorageBackend(metrics, delegate, classLoader);
            wrapped.configure(storageConfigs);
            return wrapped;
        } catch (final RuntimeException | Error e) {
            closeQuietly(classLoader, e);
            throw e;
        } catch (final ClassNotFoundException | NoSuchMethodException | InvocationTargetException
                     | InstantiationException | IllegalAccessException e) {
            closeQuietly(classLoader, e);
            throw new RuntimeException(e);
        }
    }

    private static StorageBackend instantiateStorage(
        final ClassLoader classLoader,
        final String className,
        final Metrics metrics
    ) throws ClassNotFoundException, NoSuchMethodException, InvocationTargetException,
             InstantiationException, IllegalAccessException {
        final Class<?> rawClass = classLoader.loadClass(className);
        if (!StorageBackend.class.isAssignableFrom(rawClass)) {
            throw new ConfigException(
                STORAGE_BACKEND_CLASS_CONFIG,
                className,
                "Must be a subclass of " + StorageBackend.class.getName()
            );
        }
        @SuppressWarnings("unchecked")
        final Class<? extends StorageBackend> storageClass = (Class<? extends StorageBackend>) rawClass;
        return storageClass.getDeclaredConstructor(Metrics.class).newInstance(metrics);
    }

    private static String resolveBundledBackendClassPath(final String className) {
        String subdir = null;
        for (final Map.Entry<String, String> entry : BUNDLED_BACKEND_DIRS.entrySet()) {
            if (className.startsWith(entry.getKey())) {
                subdir = entry.getValue();
                break;
            }
        }
        if (subdir == null) {
            return null;
        }
        final CodeSource codeSource = InklessConfig.class.getProtectionDomain().getCodeSource();
        if (codeSource == null) {
            return null;
        }
        final URL location = codeSource.getLocation();
        if (location == null) {
            return null;
        }
        try {
            final Path codePath = Path.of(location.toURI());
            final Path baseDir = Files.isDirectory(codePath) ? codePath : codePath.getParent();
            if (baseDir == null) {
                return null;
            }
            // Checks sibling `../inkless-storage-backends/<backend>` (release tarball layout where
            // JARs live under `libs/`) and `<dir>/inkless-storage-backends/<backend>`.
            final Path parent = baseDir.getParent();
            final Path[] candidates = parent != null
                ? new Path[] {
                    parent.resolve(BUNDLED_STORAGE_BACKENDS_DIR).resolve(subdir),
                    baseDir.resolve(BUNDLED_STORAGE_BACKENDS_DIR).resolve(subdir)
                }
                : new Path[] {baseDir.resolve(BUNDLED_STORAGE_BACKENDS_DIR).resolve(subdir)};
            for (final Path candidate : candidates) {
                if (Files.isDirectory(candidate)) {
                    return candidate.toAbsolutePath() + File.separator + "*";
                }
            }
            return null;
        } catch (final URISyntaxException e) {
            return null;
        }
    }

    private static void closeQuietly(final ChildFirstClassLoader classLoader, final Throwable primary) {
        try {
            classLoader.close();
        } catch (final IOException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    public Duration commitInterval() {
        return Duration.ofMillis(getInt(PRODUCE_COMMIT_INTERVAL_MS_CONFIG));
    }

    public int produceBufferMaxBytes() {
        return getInt(PRODUCE_BUFFER_MAX_BYTES_CONFIG);
    }

    public int produceMaxUploadAttempts() {
        return getInt(PRODUCE_MAX_UPLOAD_ATTEMPTS_CONFIG);
    }
    public Duration produceUploadBackoff() {
        return Duration.ofMillis(getInt(PRODUCE_UPLOAD_BACKOFF_MS_CONFIG));
    }


    public int fetchCacheBlockBytes() {
        return getInt(CONSUME_CACHE_BLOCK_BYTES_CONFIG);
    }

    public Duration retentionEnforcementInterval() {
        return Duration.ofMillis(getInt(RETENTION_ENFORCEMENT_INTERVAL_MS_CONFIG));
    }

    public Duration consolidationCleanupInterval() {
        return Duration.ofMillis(getInt(CONSOLIDATION_CLEANUP_INTERVAL_MS_CONFIG));
    }

    public int maxBatchesPerConsolidationCleanupRequest() {
        return getInt(CONSOLIDATION_CLEANUP_MAX_BATCHES_PER_REQUEST_CONFIG);
    }

    public Duration partitionRateWindow() {
        return Duration.ofMillis(getInt(PARTITION_RATE_WINDOW_MS_CONFIG));
    }

    public Duration fileCleanerInterval() {
        return Duration.ofMillis(getInt(FILE_CLEANER_INTERVAL_MS_CONFIG));
    }

    public Duration fileCleanerRetentionPeriod() {
        return Duration.ofMillis(getInt(FILE_CLEANER_RETENTION_PERIOD_MS_CONFIG));
    }

    public int fileCleanerMaxFilesPerCycle() {
        return getInt(FILE_CLEANER_MAX_FILES_PER_CYCLE_CONFIG);
    }

    public Duration topicPurgerInterval() {
        return Duration.ofMillis(getInt(TOPIC_PURGER_INTERVAL_MS_CONFIG));
    }

    public int topicPurgerMaxBatchesPerCycle() {
        return getInt(TOPIC_PURGER_MAX_BATCHES_PER_CYCLE_CONFIG);
    }

    public Duration crossTierLogStartReportInterval() {
        return Duration.ofMillis(getInt(CROSS_TIER_LOG_START_REPORT_INTERVAL_MS_CONFIG));
    }


    public Long cacheMaxCount() {
        return getLong(CONSUME_CACHE_MAX_COUNT_CONFIG);
    }

    public int cacheExpirationLifespanSec() {
        return getInt(CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG);
    }

    public int cacheExpirationMaxIdleSec() {
        return getInt(CONSUME_CACHE_EXPIRATION_MAX_IDLE_SEC_CONFIG);
    }

    public int produceUploadThreadPoolSize() {
        return getInt(PRODUCE_UPLOAD_THREAD_POOL_SIZE_CONFIG);
    }

    public int produceCommitBacklogMaxFiles() {
        return getInt(PRODUCE_COMMIT_BACKLOG_MAX_FILES_CONFIG);
    }

    public int fetchDataThreadPoolSize() {
        return getInt(FETCH_DATA_THREAD_POOL_SIZE_CONFIG);
    }

    public int fetchMetadataThreadPoolSize() {
        return getInt(FETCH_METADATA_THREAD_POOL_SIZE_CONFIG);
    }

    public int fetchOffsetThreadPoolSize() {
        return getInt(FETCH_OFFSET_THREAD_POOL_SIZE_CONFIG);
    }

    public int fetchLaggingConsumerThreadPoolSize() {
        return getInt(FETCH_LAGGING_CONSUMER_THREAD_POOL_SIZE_CONFIG);
    }

    /**
     * Returns the effective lagging consumer threshold in milliseconds.
     * <p>
     * If the configured value is -1 (auto), this method returns the cache expiration lifespan,
     * which serves as the default heuristic. This ensures the effective threshold is always >= cache
     * lifespan, which is why validation in the constructor skips threshold=-1 (it will automatically
     * use cache lifespan at runtime).
     * </p>
     *
     * @return the effective threshold in milliseconds (cache lifespan if configured as -1, otherwise the configured value)
     */
    public long fetchLaggingConsumerThresholdMs() {
        final long configuredValue = getLong(FETCH_LAGGING_CONSUMER_THRESHOLD_MS_CONFIG);
        if (configuredValue == -1) {
            // Use heuristic: cache TTL (provides grace period for recent data)
            return Duration.ofSeconds(getInt(CONSUME_CACHE_EXPIRATION_LIFESPAN_SEC_CONFIG)).toMillis();
        }
        return configuredValue;
    }

    public int fetchLaggingConsumerRequestRateLimit() {
        return getInt(FETCH_LAGGING_CONSUMER_REQUEST_RATE_LIMIT_CONFIG);
    }

    public int fetchLaggingConsumerMaxObjectsPerFetch() {
        return getInt(FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG);
    }

    public long fetchHedgeTtfbThresholdMs() {
        return getLong(FETCH_HEDGE_TTFB_THRESHOLD_MS_CONFIG);
    }

    public long fetchHedgeTotalTimeThresholdMs() {
        return getLong(FETCH_HEDGE_TOTAL_TIME_THRESHOLD_MS_CONFIG);
    }

    public int maxBatchesPerPartitionToFind() {
        return getInt(FETCH_FIND_BATCHES_MAX_BATCHES_PER_PARTITION_CONFIG);
    }

    public int maxBatchesPerEnforcementRequest() {
        return getInt(RETENTION_ENFORCEMENT_MAX_BATCHES_PER_REQUEST_CONFIG);
    }

    public boolean isBatchCoordinateCacheEnabled() {
        return getBoolean(CONSUME_BATCH_COORDINATE_CACHE_ENABLED_CONFIG);
    }

    public Duration batchCoordinateCacheTtl() {
        return Duration.ofMillis(getInt(CONSUME_BATCH_COORDINATE_CACHE_TTL_MS_CONFIG));
    }

    public boolean isCrossTierLogStartCacheEnabled() {
        return getBoolean(CONSUME_CROSS_TIER_LOG_START_CACHE_ENABLED_CONFIG);
    }

    public Duration crossTierLogStartCacheTtl() {
        return Duration.ofMillis(getInt(CONSUME_CROSS_TIER_LOG_START_CACHE_TTL_MS_CONFIG));
    }

    public long cacheMaxBytes() {
        return getLong(CONSUME_CACHE_MAX_BYTES_CONFIG);
    }

    public Map<String, String> clientAzListenerMap() {
        return Collections.unmodifiableMap(
            parseClientAzListenerMap(getList(CLIENT_AZ_LISTENER_MAP_CONFIG)));
    }
}
