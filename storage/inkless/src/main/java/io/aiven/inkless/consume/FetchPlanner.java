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
package io.aiven.inkless.consume;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Time;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.aiven.inkless.TimeUtils;
import io.aiven.inkless.cache.FixedBlockAlignment;
import io.aiven.inkless.cache.KeyAlignmentStrategy;
import io.aiven.inkless.cache.ObjectCache;
import io.aiven.inkless.common.ByteRange;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.control_plane.BatchInfo;
import io.aiven.inkless.control_plane.FindBatchResponse;
import io.aiven.inkless.generated.CacheKey;
import io.aiven.inkless.generated.FileExtent;
import io.aiven.inkless.storage_backend.common.ObjectFetcher;
import io.github.bucket4j.Bucket;

/**
 * Plans and executes fetch operations for diskless topics.
 *
 * <p>Execution flow:
 * <ol>
 *   <li><b>Planning:</b> Converts batch coordinates into fetch requests (merges, aligns ranges)</li>
 *   <li><b>Submission:</b> Submits requests to cache with async execution</li>
 *   <li><b>Execution:</b> Cache misses trigger remote storage fetch on executor</li>
 * </ol>
 *
 * If a fetch request hits in the cache, the corresponding future is already completed with the cached value.
 *
 * <p>This class uses async cache operations to avoid blocking threads. The cache returns
 * CompletableFuture immediately, and actual fetches run on the provided executor.
 */
public class FetchPlanner implements Supplier<List<FetchPlanner.FetchRequestWithFuture>> {

    static final long UNBOUNDED_COLD_OBJECT_BYTES = Long.MAX_VALUE;
    static final int UNBOUNDED_LAGGING_OBJECTS = Integer.MAX_VALUE;

    private final Time time;
    private final ObjectKeyCreator objectKeyCreator;
    private final KeyAlignmentStrategy keyAlignment;
    private final ObjectCache cache;
    private final ObjectFetcher objectFetcher;
    // Executor for fetching data from remote storage.
    // Will only be used for recent data (hot path) if lagging consumer support feature is enabled.
    private final ExecutorService fetchDataExecutor;
    private final ExecutorService laggingFetchDataExecutor;
    private final ObjectFetcher laggingObjectFetcher;
    private final long laggingConsumerThresholdMs;
    private final Bucket laggingRateLimiter;
    private final ScheduledExecutorService hedgeScheduler;
    private final long hedgeTtfbThresholdMs;
    private final long hedgeTotalTimeThresholdMs;
    private final ConcurrentHashMap<CompletableFuture<?>, AtomicBoolean> hedgeGuards;
    private final Map<TopicIdPartition, FindBatchResponse> batchCoordinates;
    private final boolean isConsolidationFetch;
    private final long maxColdObjectBytes;
    private final int maxLaggingObjects;
    private final InklessFetchMetrics metrics;

    public FetchPlanner(
        Time time,
        ObjectKeyCreator objectKeyCreator,
        KeyAlignmentStrategy keyAlignment,
        ObjectCache cache,
        ObjectFetcher objectFetcher,
        ExecutorService fetchDataExecutor,
        ObjectFetcher laggingObjectFetcher,
        long laggingConsumerThresholdMs,
        Bucket laggingRateLimiter,
        ExecutorService laggingFetchDataExecutor,
        ScheduledExecutorService hedgeScheduler,
        long hedgeTtfbThresholdMs,
        long hedgeTotalTimeThresholdMs,
        ConcurrentHashMap<CompletableFuture<?>, AtomicBoolean> hedgeGuards,
        Map<TopicIdPartition, FindBatchResponse> batchCoordinates,
        boolean isConsolidationFetch,
        long maxColdObjectBytes,
        int maxLaggingObjects,
        InklessFetchMetrics metrics
    ) {
        this.time = time;
        this.objectKeyCreator = objectKeyCreator;
        this.keyAlignment = keyAlignment;
        this.cache = cache;
        this.objectFetcher = objectFetcher;
        this.fetchDataExecutor = fetchDataExecutor;
        this.laggingObjectFetcher = laggingObjectFetcher;
        this.laggingFetchDataExecutor = laggingFetchDataExecutor;
        this.laggingConsumerThresholdMs = laggingConsumerThresholdMs;
        this.laggingRateLimiter = laggingRateLimiter;
        this.hedgeScheduler = hedgeScheduler;
        this.hedgeTtfbThresholdMs = hedgeTtfbThresholdMs;
        this.hedgeTotalTimeThresholdMs = hedgeTotalTimeThresholdMs;
        this.hedgeGuards = hedgeGuards;
        this.batchCoordinates = batchCoordinates;
        this.isConsolidationFetch = isConsolidationFetch;
        this.maxColdObjectBytes = maxColdObjectBytes;
        this.maxLaggingObjects = maxLaggingObjects;
        this.metrics = metrics;
    }

    /**
     * Executes the fetch plan: plans requests, submits to cache, returns futures.
     *
     * @return list of fetch requests paired with their futures
     */
    @Override
    public List<FetchRequestWithFuture> get() {
        return plan().requestsWithFutures();
    }

    /**
     * Executes the fetch plan and returns both admitted batch coordinates and submitted futures.
     *
     * <p>Admits batches in partition round-robin order by batch index so every partition's earliest
     * batch enters the executor queue first. Partitions and batches past {@code maxColdObjectBytes}
     * or {@code maxLaggingObjects} (both floored at {@code 0} with a shared request-level
     * first-batch grant) become trimmed or empty {@code Errors.NONE} responses so
     * {@code FetchCompleter} returns a contiguous prefix.
     *
     * @return the admitted batch coordinates paired with their submitted fetch futures
     */
    PlannedFetch plan() {
        return TimeUtils.measureDurationMsSupplier(
            time,
            () -> {
                final PlannedJobs plannedJobs = planJobsWithCoordinates(batchCoordinates);
                return new PlannedFetch(
                    plannedJobs.batchCoordinates(),
                    submitAllRequests(plannedJobs.requests())
                );
            },
            metrics::fetchPlanFinished
        );
    }

    /**
     * Plans fetch jobs from batch coordinates.
     *
     * <p>Filters out responses with errors and groups batches by object key.
     * If all responses have errors or batchCoordinates is empty, returns an empty list,
     * which the caller handles without submitting fetch requests.
     *
     * @param batchCoordinates map of partition to batch information
     * @return list of planned fetch requests (empty if no valid batches found)
     */
    List<ObjectFetchRequest> planJobs(final Map<TopicIdPartition, FindBatchResponse> batchCoordinates) {
        return planJobsWithCoordinates(batchCoordinates).requests();
    }

    private PlannedJobs planJobsWithCoordinates(final Map<TopicIdPartition, FindBatchResponse> coordinates) {
        // Bound physical cold-path object bytes and lagging object count per fetch before submitting
        // storage requests. Without the byte cap, small batches scattered across multi-partition WAL
        // objects amplify a bounded logical fetch into gigabytes pinned on heap in `allOfFileExtents`.
        // Without the object cap, thousands of tiny distinct cold objects fit inside `fetch.max.bytes`
        // yet overflow the lagging executor's bounded queue.
        // Treat <= 0 as a 0 budget (only the request-level first-batch grant passes) so a client
        // setting `fetch.max.bytes=0` or a full lagging queue can't turn off budgeting.
        final long effectiveMaxColdBytes = Math.max(0L, maxColdObjectBytes);
        final int effectiveMaxLaggingObjects = Math.max(0, maxLaggingObjects);
        final long planTimeMs = time.milliseconds();
        final boolean fixedBlockAlignment = keyAlignment instanceof FixedBlockAlignment;
        // Classify each object's recency across all successful coordinates before trimming so a
        // later recent batch in the same WAL object selects the hot cache path for the whole object.
        final Map<String, Long> objectMaxTimestamps = new HashMap<>();
        for (final FindBatchResponse response : coordinates.values()) {
            if (response.errors() == Errors.NONE) {
                for (final BatchInfo batch : response.batches()) {
                    objectMaxTimestamps.merge(batch.objectKey(), batch.metadata().batchMaxTimestamp(), Math::max);
                }
            }
        }
        // Pre-seed `admittedCoordinates` in request order so post-loop updates to trimmed
        // partitions modify existing `LinkedHashMap` entries in place without altering order.
        final Map<TopicIdPartition, FindBatchResponse> admittedCoordinates = new LinkedHashMap<>(coordinates.size());
        final List<PartitionPlanState> activePartitions = new ArrayList<>(coordinates.size());
        for (final Map.Entry<TopicIdPartition, FindBatchResponse> entry : coordinates.entrySet()) {
            final TopicIdPartition tidp = entry.getKey();
            final FindBatchResponse response = entry.getValue();
            admittedCoordinates.put(tidp, response);
            if (response.errors() != Errors.NONE) {
                continue;
            }
            if (response.batches().isEmpty()) {
                metrics.recordFetchBatchSize(0);
                continue;
            }
            activePartitions.add(new PartitionPlanState(tidp, response));
        }

        final Map<String, ObjectPlanState> objectStates = new LinkedHashMap<>();
        long plannedColdBytes = 0L;
        int plannedLaggingObjects = 0;
        int admittedTotalBatches = 0;

        // Plan in partition round-robin by batch index so `objectStates` admits and queues every
        // partition's batch 0 first. Even if concurrent fetches overflow the lagging queue,
        // `AbortPolicy` rejects trailing batch indices while batch 0..k-1 still commit progress.
        // Reuse two buffers across rounds to avoid allocating a list per batch index.
        List<PartitionPlanState> round = new ArrayList<>(activePartitions);
        List<PartitionPlanState> nextRound = new ArrayList<>(activePartitions.size());
        int batchIndex = 0;
        while (!round.isEmpty()) {
            nextRound.clear();
            for (final PartitionPlanState part : round) {
                final List<BatchInfo> batches = part.response.batches();
                final BatchInfo batch = batches.get(batchIndex);
                final String objectKey = batch.objectKey();
                final ObjectPlanState state = objectStates.get(objectKey);
                final long objectMaxTs = state != null ? state.maxTimestamp : objectMaxTimestamps.get(objectKey);
                final boolean objectLagging = state != null ? state.lagging : isLagging(objectMaxTs, planTimeMs);
                final boolean objectIsCold = isConsolidationFetch || objectLagging;
                final ByteRange batchRange = batch.metadata().range();
                final long oldColdBytes = state == null ? 0L : state.coldBytes;
                final Set<ByteRange> batchAlignedBlocks = (!objectLagging && fixedBlockAlignment)
                    ? keyAlignment.align(List.of(batchRange))
                    : Set.of();
                final long newColdBytes = computeColdBytes(
                    state, batchRange, batchAlignedBlocks, objectIsCold, objectLagging, fixedBlockAlignment
                );
                final long deltaBytes = newColdBytes - oldColdBytes;
                // Lagging consumer objects use `BoundingRangeAlignment` (1 task per distinct object);
                // co-located batches in an already-admitted object and hot-path objects cost 0 slots.
                final int deltaLaggingObjects = (state == null && objectLagging && !isConsolidationFetch) ? 1 : 0;

                // Only enforce budgets when this batch adds cold bytes or a new lagging object: hot
                // (cached) partitions and co-located batches inside an already-planned extent stay
                // exempt. Request-level `minOneMessage` grant: always admit the first batch so an
                // oversized extent or a saturated lagging queue still probes instead of spinning empty.
                final boolean exceedsBytes = deltaBytes > 0L
                    && deltaBytes > effectiveMaxColdBytes - plannedColdBytes;
                final boolean exceedsObjects = deltaLaggingObjects > 0
                    && plannedLaggingObjects >= effectiveMaxLaggingObjects;
                if (admittedTotalBatches > 0 && (exceedsBytes || exceedsObjects)) {
                    // Drop this partition from later rounds so admitted batches remain a contiguous prefix.
                    continue;
                }

                final ObjectPlanState targetState = state != null
                    ? state
                    : objectStates.computeIfAbsent(objectKey, k -> new ObjectPlanState(objectMaxTs, objectLagging));
                targetState.add(batchRange, newColdBytes, batchAlignedBlocks);
                plannedColdBytes += deltaBytes;
                plannedLaggingObjects += deltaLaggingObjects;
                admittedTotalBatches++;
                part.admittedBatches.add(batch);
                // Advance only admitted partitions that still have more batches into `nextRound`.
                // Exhausted or budget-rejected partitions drop out permanently, avoiding wasted
                // passes and preventing a later co-located batch from creating an offset gap.
                if (batchIndex + 1 < batches.size()) {
                    nextRound.add(part);
                }
            }
            final List<PartitionPlanState> completedRound = round;
            round = nextRound;
            nextRound = completedRound;
            batchIndex++;
        }

        // Replace trimmed partitions with their admitted prefix (or empty `Errors.NONE`) while
        // preserving `logStartOffset` and `highWatermark` so `FetchCompleter` returns valid metadata.
        for (final PartitionPlanState part : activePartitions) {
            metrics.recordFetchBatchSize(part.admittedBatches.size());
            if (part.admittedBatches.size() < part.response.batches().size()) {
                admittedCoordinates.put(
                    part.tidp,
                    FindBatchResponse.success(
                        part.admittedBatches,
                        part.response.logStartOffset(),
                        part.response.highWatermark()
                    )
                );
            }
        }

        metrics.recordFetchObjectsSize(objectStates.size());

        final List<ObjectFetchRequest> requests = objectStates.entrySet().stream()
            .flatMap(e -> createFetchRequestsFromState(e.getKey(), e.getValue(), fixedBlockAlignment))
            .collect(Collectors.toList());
        return new PlannedJobs(admittedCoordinates, requests);
    }

    private long computeColdBytes(
        final ObjectPlanState state,
        final ByteRange batchRange,
        final Set<ByteRange> batchAlignedBlocks,
        final boolean candidateIsCold,
        final boolean candidateLagging,
        final boolean fixedBlockAlignment
    ) {
        if (!candidateIsCold) {
            return 0L;
        }
        if (candidateLagging) {
            final long batchEnd = batchRange.offset() + batchRange.size();
            final long minOffset = state == null ? batchRange.offset() : Math.min(state.minOffset, batchRange.offset());
            final long maxEnd = state == null ? batchEnd : Math.max(state.maxEnd, batchEnd);
            return maxEnd - minOffset;
        }
        // FixedBlockAlignment is additive per range, so compute incremental block bytes in O(1)
        // instead of re-aligning all prior batches in this object.
        if (fixedBlockAlignment) {
            long alignedBytes = state == null ? 0L : state.alignedBlockBytes;
            for (final ByteRange block : batchAlignedBlocks) {
                if (state == null || !state.alignedBlocks.contains(block)) {
                    alignedBytes += block.size();
                }
            }
            return alignedBytes;
        }
        final List<ByteRange> candidateRanges;
        if (state == null) {
            candidateRanges = List.of(batchRange);
        } else {
            candidateRanges = new ArrayList<>(state.ranges.size() + 1);
            candidateRanges.addAll(state.ranges);
            candidateRanges.add(batchRange);
        }
        long alignedBytes = 0L;
        for (final ByteRange aligned : keyAlignment.align(candidateRanges)) {
            alignedBytes += aligned.size();
        }
        return alignedBytes;
    }

    private Stream<ObjectFetchRequest> createFetchRequestsFromState(
        final String objectKey,
        final ObjectPlanState state,
        final boolean fixedBlockAlignment
    ) {
        final boolean lagging = state.lagging;
        final Set<ByteRange> fetchRanges = lagging
            ? Set.of(new ByteRange(state.minOffset, state.maxEnd - state.minOffset))
            : (fixedBlockAlignment ? state.alignedBlocks : keyAlignment.align(state.ranges));
        return fetchRanges.stream()
            .map(byteRange -> new ObjectFetchRequest(
                objectKeyCreator.from(objectKey),
                byteRange,
                state.maxTimestamp,
                lagging
            ));
    }

    private static final class PartitionPlanState {
        private final TopicIdPartition tidp;
        private final FindBatchResponse response;
        private final List<BatchInfo> admittedBatches;

        private PartitionPlanState(final TopicIdPartition tidp, final FindBatchResponse response) {
            this.tidp = tidp;
            this.response = response;
            this.admittedBatches = new ArrayList<>(response.batches().size());
        }
    }

    private static final class ObjectPlanState {
        private final List<ByteRange> ranges = new ArrayList<>();
        private final Set<ByteRange> alignedBlocks = new HashSet<>();
        private final long maxTimestamp;
        private final boolean lagging;
        private long minOffset = Long.MAX_VALUE;
        private long maxEnd = Long.MIN_VALUE;
        private long alignedBlockBytes = 0L;
        private long coldBytes = 0L;

        private ObjectPlanState(final long maxTimestamp, final boolean lagging) {
            this.maxTimestamp = maxTimestamp;
            this.lagging = lagging;
        }

        private void add(
            final ByteRange range,
            final long updatedColdBytes,
            final Set<ByteRange> batchAlignedBlocks
        ) {
            ranges.add(range);
            minOffset = Math.min(minOffset, range.offset());
            maxEnd = Math.max(maxEnd, range.offset() + range.size());
            coldBytes = updatedColdBytes;
            for (final ByteRange block : batchAlignedBlocks) {
                if (alignedBlocks.add(block)) {
                    alignedBlockBytes += block.size();
                }
            }
        }
    }

    private record PlannedJobs(
        Map<TopicIdPartition, FindBatchResponse> batchCoordinates,
        List<ObjectFetchRequest> requests
    ) {}

    public record PlannedFetch(
        Map<TopicIdPartition, FindBatchResponse> batchCoordinates,
        List<FetchRequestWithFuture> requestsWithFutures
    ) {}

    /**
     * Determines if data with the given timestamp should use the cold (lagging) path.
     * This decision is computed once during planning and carried through via {@link ObjectFetchRequest#lagging()}
     * to ensure range strategy (aligned vs bounding) and execution path (cache vs bypass) stay consistent.
     */
    private boolean isLagging(final long timestamp, final long currentTimeMs) {
        final boolean laggingFeatureEnabled = laggingFetchDataExecutor != null && laggingObjectFetcher != null;
        if (!laggingFeatureEnabled) {
            return false;
        }
        final long dataAge = Math.max(0, currentTimeMs - timestamp);
        return dataAge > laggingConsumerThresholdMs;
    }

    private List<FetchRequestWithFuture> submitAllRequests(final List<ObjectFetchRequest> requests) {
        return requests.stream()
            .map(this::submitSingleRequest)
            .collect(Collectors.toList());
    }

    private FetchRequestWithFuture submitSingleRequest(final ObjectFetchRequest request) {
        if (!request.lagging() && !isConsolidationFetch) {
            // Hot path: up-to-date consumers use cache + recentDataExecutor
            // Do not use this path when it is a consolidation fetch request
            metrics.recordRecentDataRequest();
            // Per-caller TTFB signal: set by the load function's TTFB callback when first byte arrives.
            // On a cache dedup (computeIfAbsent returns an existing in-flight future), the load function
            // doesn't run, so this flag stays false — but with per-key hedge dedup (hedgeGuards),
            // at most one hedge fires per primary regardless of how many callers have stale TTFB flags.
            final AtomicBoolean firstByteReceived = new AtomicBoolean(false);
            // Set by the cache on the calling thread before computeIfAbsent returns when this caller's load
            // was registered, so it cannot be observed stale the way the load body itself can.
            final AtomicBoolean loadStarted = new AtomicBoolean(false);
            // Taken in the registration callback, which the cache runs at the moment the load is handed
            // to the executor: capturing before computeIfAbsent would fold the cache lookup into the queue wait.
            final AtomicReference<Instant> submittedAt = new AtomicReference<>();
            final CompletableFuture<FileExtent> primary = cache.computeIfAbsent(
                request.toCacheKey(),
                k -> {
                    recordQueueTime(submittedAt.get());
                    final FileExtent fileExtent = fetchFileExtent(objectFetcher, request, firstByteReceived);
                    metrics.recordStorageBytesIn(fileExtent.data().length);
                    return fileExtent;
                },
                fetchDataExecutor,
                () -> {
                    loadStarted.set(true);
                    submittedAt.set(TimeUtils.durationMeasurementNow(time));
                }
            );
            // This caller starting the load means a miss whatever isDone() reports by now: the load may already
            // have finished on the fetch executor. Only when it did not start does isDone() separate a value that
            // was already cached from coalescing onto another caller's in-flight load.
            final boolean alreadyCached = !loadStarted.get() && primary.isDone();
            primary.thenAccept(fileExtent -> {
                metrics.recordDisklessBytesOut(fileExtent.data().length);
                if (alreadyCached) {
                    metrics.recordCacheHitBytes(fileExtent.data().length);
                }
            });
            // Hot path: no rate limiting, timers start immediately (completedFuture runs thenRun inline).
            return new FetchRequestWithFuture(
                request,
                withHedge(primary, objectFetcher, request, fetchDataExecutor, false, firstByteReceived,
                    CompletableFuture.completedFuture(null)),
                false
            );
        } else {
            // Consolidation recent data: check cache without writing on miss.
            // Hot data may already be cached by a regular consumer fetch — reuse it for free.
            // On miss, fall through to the cold fetch without populating the cache.
            if (isConsolidationFetch) {
                try {
                    // cache.get() joins the in-flight load if a concurrent consumer is already fetching
                    // this key, so it can briefly block. That block lands on a consolidation metadata
                    // thread (this runs on the dedicated consolidation executor, never a consumer-facing
                    // one), and waiting for an ongoing fetch is cheaper than a redundant cold fetch.
                    final FileExtent cached = cache.get(request.toCacheKey());
                    if (cached != null) {
                        // A cache hit is hot reuse of consumer-cached data, not a cold fetch,
                        // so count it as recent data.
                        // This keeps the hot/cold split intact on the consolidation metrics group:
                        // RecentDataRequestRate covers cache-hit peeks,
                        // LaggingConsumerRequestRate covers only true cold fetches below.
                        metrics.recordRecentDataRequest();
                        return new FetchRequestWithFuture(request, CompletableFuture.completedFuture(cached), false);
                    }
                } catch (final CompletionException | CancellationException e) {
                    // cache.get() joins an in-flight future.
                    // join() throws only CompletionException (the concurrent consumer fetch failed),
                    // or CancellationException (it was cancelled, thrown unwrapped),
                    // so catching both is exhaustive: a failed peek can never fail the consolidation fetch.
                    // Record it so a systemic cache-load failure that silently forces the cold path stays visible,
                    // then fall through to the cold fetch.
                    metrics.cacheFetchFailed();
                }
            }
            // Cold path: lagging consumers bypass cache, use dedicated executor with rate limiting.
            // Cache bypass rationale: Objects are multi-partition blobs, caching them would evict hot data
            // and provide little benefit to the lagging consumer. Backpressure via AbortPolicy: queue full
            // → RejectedExecutionException → Kafka error handler → consumer backs off (fetch purgatory).
            metrics.recordLaggingConsumerRequest();
            try {
                final AtomicBoolean firstByteReceived = new AtomicBoolean(false);
                // Signal that defers hedge timer scheduling until the actual fetch starts (after rate limiting).
                // This prevents hedges from firing while the primary is waiting for a rate limit token.
                final CompletableFuture<Void> fetchStarted = new CompletableFuture<>();
                final Instant submittedAt = TimeUtils.durationMeasurementNow(time);
                final CompletableFuture<FileExtent> primary = CompletableFuture.supplyAsync(() -> {
                        // Measured before rate limiting, which is metered separately and happens on this thread
                        recordQueueTime(submittedAt);
                        // Apply rate limiting if configured (rate limit > 0)
                        if (laggingRateLimiter != null) {
                            applyRateLimit(); // InterruptedException here is wrapped in FetchException
                        }
                        // Signal that rate limiting is done and the fetch is starting.
                        // Hedge timers begin counting from this point.
                        fetchStarted.complete(null);
                        final FileExtent fileExtent = chargeWhileFetching(request,
                            () -> fetchFileExtent(laggingObjectFetcher, request, firstByteReceived));
                        metrics.recordStorageLaggingBytesIn(fileExtent.data().length);
                        metrics.recordDisklessBytesOut(fileExtent.data().length);
                        return fileExtent;
                    },
                    laggingFetchDataExecutor
                ).whenComplete((result, throwable) -> {
                    // Safety net: ensure fetchStarted completes even on failure (e.g., applyRateLimit() throws).
                    // Prevents thenRun callbacks from becoming permanent GC roots.
                    // No-op if already completed by the happy path above.
                    fetchStarted.complete(null);
                    // Track async rejections that occur during task execution:
                    // - RejectedExecutionException: rejection when executor is shut down or queue is full.
                    //   This may surface either as the throwable itself or as its cause (e.g., via CompletionException).
                    // Note: InterruptedException and FetchException are treated as fetch operation failures,
                    // not as backpressure/capacity rejections.
                    if (throwable != null) {
                        final Throwable cause = throwable.getCause();
                        final boolean isRejected =
                            throwable instanceof RejectedExecutionException
                                || cause instanceof RejectedExecutionException;
                        if (isRejected) {
                            metrics.recordLaggingConsumerRejection();
                        }
                    }
                });
                // Cold path: timers deferred until fetchStarted completes (after rate limiting).
                return new FetchRequestWithFuture(
                    request,
                    withHedge(primary, laggingObjectFetcher, request, laggingFetchDataExecutor, true,
                        firstByteReceived, fetchStarted),
                    true
                );
            } catch (final RejectedExecutionException e) {
                // Sync rejection (executor shut down or queue full at submission) - return failed future
                // instead of propagating exception. This allows allOfFileExtents to handle the failure
                // gracefully, returning empty FileExtent for this partition while other partitions
                // (hot path) can still succeed.
                // Metrics recorded here since the task never executes (vs async rejection tracked in whenComplete).
                metrics.recordLaggingConsumerRejection();
                return new FetchRequestWithFuture(request, CompletableFuture.failedFuture(e), true);
            }
        }
    }

    // Wraps a primary future with hedging: schedules timer(s) that fire a competing fetch if the
    // primary is too slow. Two triggers: TTFB (stuck connection) and total-time (slow transfer).
    // Timers run on the hedge scheduler; actual fetches run on the data executor.
    //
    // Timer deferral: timers are scheduled inside fetchStarted.thenRun(), so they only start
    // counting once the actual fetch begins. For the hot path (no rate limiting), fetchStarted
    // is already complete and thenRun executes inline — no behavioral change. For the cold path,
    // timers are deferred until after rate limiting completes, preventing premature hedges during
    // intentional backpressure.
    //
    // Race resolution: hedge calls primary.complete(value) — CF.complete() is a CAS, first caller wins.
    // This makes hedging transparent to the cache (cache holds a reference to primary).
    //
    // Per-key dedup: hedgeFired is shared across all callers of the same primary (via hedgeGuards map).
    // On cache dedup, N concurrent callers share the same primary and the same guard — at most one
    // hedge fires per primary, preventing hedge storms under high fan-out. The guard is removed
    // when the primary completes.
    //
    // Early exits: returns primary as-is when disabled (null scheduler) or already complete (cache hit).
    // Fast failures propagate immediately — hedging mitigates slow responses, not errors.
    private CompletableFuture<FileExtent> withHedge(
        final CompletableFuture<FileExtent> primary,
        final ObjectFetcher fetcher,
        final ObjectFetchRequest request,
        final ExecutorService executor,
        final boolean cacheBypassing,
        final AtomicBoolean firstByteReceived,
        final CompletableFuture<Void> fetchStarted
    ) {
        if (hedgeScheduler == null || primary.isDone()) {
            return primary;
        }

        if (hedgeTtfbThresholdMs <= 0 && hedgeTotalTimeThresholdMs <= 0) {
            // Both thresholds are 0 — no hedging
            return primary;
        }

        // Per-key dedup: all callers sharing the same primary (via cache dedup) share one guard.
        // At most one hedge fires per primary, regardless of concurrent caller count.
        // whenCompleteAsync ensures remove never runs inline during computeIfAbsent.
        final AtomicBoolean hedgeFired = hedgeGuards.computeIfAbsent(primary, k -> {
            k.whenCompleteAsync((v, e) -> hedgeGuards.remove(k), hedgeScheduler);
            return new AtomicBoolean(false);
        });
        final List<ScheduledFuture<?>> timers = new CopyOnWriteArrayList<>();

        // Schedule timers only after the fetch actually starts (fetchStarted completes).
        // For hot path: fetchStarted is already complete, thenRun executes inline on this thread.
        // For cold path: thenRun executes on the executor thread that completed fetchStarted
        // (after rate limiting). If fetchStarted never completes (sync rejection), no timers fire.
        fetchStarted.thenRun(() -> {
            // If primary already completed (e.g., fast fetch right after rate limit), skip scheduling.
            if (primary.isDone()) {
                return;
            }
            try {
                // TTFB trigger: fire hedge if first byte hasn't arrived within threshold
                if (hedgeTtfbThresholdMs > 0) {
                    timers.add(hedgeScheduler.schedule(() -> {
                        if (!primary.isDone() && !firstByteReceived.get()) {
                            tryFireHedge(hedgeFired, primary, fetcher, request, executor, cacheBypassing,
                                metrics::recordHedgeTtfbTriggered);
                        }
                    }, hedgeTtfbThresholdMs, TimeUnit.MILLISECONDS));
                }

                // Total-time trigger: fire hedge if primary hasn't completed within threshold
                if (hedgeTotalTimeThresholdMs > 0) {
                    timers.add(hedgeScheduler.schedule(() -> {
                        if (!primary.isDone()) {
                            tryFireHedge(hedgeFired, primary, fetcher, request, executor, cacheBypassing,
                                metrics::recordHedgeTotalTimeTriggered);
                        }
                    }, hedgeTotalTimeThresholdMs, TimeUnit.MILLISECONDS));
                }
            } catch (final RejectedExecutionException e) {
                // Scheduler shut down — cancel any timer that was already scheduled before the failure.
                timers.forEach(timer -> timer.cancel(false));
            }
        });

        // Cancel timers when primary completes (naturally or via hedge).
        // If thenRun hasn't fired yet, timers list is empty and this is a no-op.
        // Timer lambdas additionally check primary.isDone() as a safety guard.
        primary.whenComplete((value, error) ->
            timers.forEach(timer -> timer.cancel(false))
        );

        return primary;
    }

    // Fires a single hedge request. Runs on the hedge scheduler thread — must never block.
    // All operations are non-blocking: CAS, meter marks, and supplyAsync (only enqueues a task;
    // actual I/O runs on the data executor). Executor-full → RejectedExecutionException thrown
    // immediately and caught.
    //
    // Rate limiting: hedges intentionally bypass the lagging consumer rate limiter. A rate-limited
    // hedge would be equally slow as the primary — useless. Hedges are bounded by:
    // (1) per-key dedup (hedgeGuards CAS) — at most one hedge per primary, and
    // (2) executor capacity — submission to a full executor is rejected immediately.
    // Timer deferral (fetchStarted signal) ensures hedges only fire when the actual fetch is slow,
    // not when the primary is waiting on the rate limiter.
    //
    // The losing fetch (primary or hedge) is not cancelled — CF.cancel() doesn't interrupt S3/GCS
    // I/O, so the request runs to completion regardless. The loser's complete() is a no-op.
    private void tryFireHedge(
        final AtomicBoolean hedgeFired,
        final CompletableFuture<FileExtent> primary,
        final ObjectFetcher fetcher,
        final ObjectFetchRequest request,
        final ExecutorService executor,
        final boolean cacheBypassing,
        final Runnable triggerMetric
    ) {
        // There is a small race between the timer's !primary.isDone() check and this CAS —
        // the primary can complete in between, causing an unnecessary hedge. This is intentionally
        // non-blocking: eliminating the race would require synchronizing with primary completion,
        // adding contention on the hot path. The trade-off is an occasional redundant fetch whose
        // primary.complete() is a no-op. HedgeWonRate remains accurate; HedgeRequestRate may be
        // slightly inflated, which is acceptable for monitoring purposes.
        if (hedgeFired.compareAndSet(false, true)) {
            metrics.recordHedgeRequest();
            triggerMetric.run();
            try {
                final Supplier<FileExtent> fetch = () -> fetchFileExtent(fetcher, request);
                // A hedge allocates a second buffer that lives alongside the primary's: the loser is
                // never cancelled, so both are real until each finishes.
                final CompletableFuture<FileExtent> hedge = CompletableFuture.supplyAsync(
                    cacheBypassing ? () -> chargeWhileFetching(request, fetch) : fetch, executor
                );
                hedge.whenComplete((value, error) -> {
                    if (error == null && primary.complete(value)) {
                        metrics.recordHedgeWon();
                    }
                });
            } catch (final RejectedExecutionException ignored) {
                // Executor full — fall back to primary only
            }
        }
    }

    // Applies request-based rate limiting by blocking executor thread until token available.
    // Always records wait time (including zero-wait) for accurate latency histogram.
    // Note: If interrupted, the duration is still recorded before the exception is thrown.
    private void applyRateLimit() {
            TimeUtils.measureDurationMs(time, () -> {
                try {
                    laggingRateLimiter.asBlocking().consume(1);
                } catch (final InterruptedException e) {
                    // Rate limit wait was interrupted (typically during shutdown).
                    // Preserve interrupt status for executor framework, but wrap in FetchException
                    // to indicate this is a fetch failure, not a rejection (executor capacity issue).
                    //
                    // Note: This is distinct from executor shutdown interruption caught in whenComplete,
                    // which occurs during fetchFileExtent and IS tracked as rejection. Rate limit
                    // interruption is a fetch operation failure, not a capacity/backpressure issue.
                    //
                    // The duration is still recorded by measureDurationMs even when an exception is thrown.
                    Thread.currentThread().interrupt();
                    throw new FetchException("Rate limit wait interrupted for lagging consumer", e);
                }
            }, metrics::recordRateLimitWaitTime);
    }

    // Charged here, not at submission: a queued job holds no buffer yet.
    private FileExtent chargeWhileFetching(final ObjectFetchRequest request, final Supplier<FileExtent> fetch) {
        final long bytes = request.byteRange().size();
        metrics.addInFlightLaggingObjectBytes(bytes);
        try {
            return fetch.get();
        } finally {
            metrics.addInFlightLaggingObjectBytes(-bytes);
        }
    }

    private void recordQueueTime(final Instant submittedAt) {
        metrics.fetchQueueFinished(
            Duration.between(submittedAt, TimeUtils.durationMeasurementNow(time)).toMillis());
    }

    /**
     * Fetches a file extent from remote storage, signaling when the first byte is received.
     * The {@code firstByteReceived} flag is set by the TTFB callback before the metrics callback,
     * enabling the TTFB hedge trigger to detect stuck connections.
     */
    private FileExtent fetchFileExtent(
        final ObjectFetcher fetcher,
        final ObjectFetchRequest request,
        final AtomicBoolean firstByteReceived
    ) {
        final Consumer<Long> ttfbCallback = ttfbMs -> {
            firstByteReceived.set(true);
            metrics.fetchFirstByteFinished(ttfbMs);
        };
        try {
            final FileFetchJob job = new FileFetchJob(
                time,
                fetcher,
                request.objectKey(),
                request.byteRange(),
                metrics::fetchFileFinished,
                ttfbCallback
            );
            final FileExtent fileExtent = job.call();
            metrics.cacheEntrySize(fileExtent.data().length);
            return fileExtent;
        } catch (final Exception e) {
            throw new FileFetchException(e);
        }
    }

    /**
     * Fetches a file extent from remote storage.
     *
     * @param request the fetch request with object key and byte range
     * @return the fetched file extent
     * @throws FileFetchException if remote fetch fails
     */
    private FileExtent fetchFileExtent(final ObjectFetcher fetcher, final ObjectFetchRequest request) {
        try {
            final FileFetchJob job = new FileFetchJob(
                time,
                fetcher,
                request.objectKey(),
                request.byteRange(),
                metrics::fetchFileFinished,
                metrics::fetchFirstByteFinished
            );
            final FileExtent fileExtent = job.call();

            // Record cache entry size for monitoring
            metrics.cacheEntrySize(fileExtent.data().length);

            return fileExtent;
        } catch (final Exception e) {
            throw new FileFetchException(e);
        }
    }

    /**
     * Represents a request to fetch objects from diskless storage.
     * Contains all information needed to fetch and cache a file extent.
     *
     * @param objectKey the storage object key
     * @param byteRange the range of bytes to fetch
     * @param timestamp the maximum timestamp from batches.
     *                  Using max instead of min because if ANY batch in the object is recent,
     *                  we treat the entire fetch as hot path to prioritize recent data access.
     * @param lagging   pre-computed lagging decision from planning phase, ensuring range strategy
     *                  (aligned vs bounding) and execution path (cache vs bypass) stay consistent.
     */
    record ObjectFetchRequest(
        ObjectKey objectKey,
        ByteRange byteRange,
        long timestamp,
        boolean lagging
    ) {
        /**
         * Converts to cache key for deduplication.
         *
         * <p>Note: timestamp is intentionally excluded from cache key.
         * Timestamp determines hot/cold path routing but doesn't affect cache identity:
         * only the hot path uses the object cache, while the cold path bypasses the cache
         * entirely. For a given object+range, the returned data is identical regardless of
         * timestamp, so using just object+range as the cache key is safe and ensures both
         * hot-path fetches for the same region share a single cache entry.
         */
        CacheKey toCacheKey() {
            return new CacheKey()
                .setObject(objectKey.value())
                .setRange(new CacheKey.ByteRange()
                    .setOffset(byteRange.offset())
                    .setLength(byteRange.size()));
        }
    }

    /**
     * Pairs an ObjectFetchRequest with its corresponding CompletableFuture.
     * This allows preserving request information (object key, range) even when the fetch fails.
     *
     * @param cacheBypassing true if the fetch does not go through the object cache, so nothing but
     *                       this request holds what it returns. A hot-path miss is not bypassing:
     *                       {@code computeIfAbsent} registers the entry before the load runs.
     */
    public record FetchRequestWithFuture(
        ObjectFetchRequest request,
        CompletableFuture<FileExtent> future,
        boolean cacheBypassing
    ) {}
}
