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
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.aiven.inkless.cache.CaffeineCache;
import io.aiven.inkless.cache.FixedBlockAlignment;
import io.aiven.inkless.cache.KeyAlignmentStrategy;
import io.aiven.inkless.cache.NullCache;
import io.aiven.inkless.cache.ObjectCache;
import io.aiven.inkless.common.ByteRange;
import io.aiven.inkless.common.InklessThreadFactory;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.common.PlainObjectKey;
import io.aiven.inkless.consume.FetchPlanner.ObjectFetchRequest;
import io.aiven.inkless.control_plane.BatchInfo;
import io.aiven.inkless.control_plane.BatchMetadata;
import io.aiven.inkless.control_plane.FindBatchResponse;
import io.aiven.inkless.generated.CacheKey;
import io.aiven.inkless.generated.FileExtent;
import io.aiven.inkless.storage_backend.common.ObjectFetcher;
import io.github.bucket4j.Bucket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Structure:
 * - Core Planning Tests: Basic fetch planning logic (no execution)
 * - Execution Tests (No Lagging Consumer Feature): Tests with feature disabled
 * - Lagging Consumer Feature Tests: Tests validating hot/cold path separation
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class FetchPlannerTest {
    static final String OBJECT_KEY_PREFIX = "prefix";
    static final ObjectKeyCreator OBJECT_KEY_CREATOR = ObjectKey.creator(OBJECT_KEY_PREFIX, false);
    static final String OBJECT_KEY_A_MAIN_PART = "a";
    static final String OBJECT_KEY_B_MAIN_PART = "b";
    static final ObjectKey OBJECT_KEY_A = PlainObjectKey.create(OBJECT_KEY_PREFIX, OBJECT_KEY_A_MAIN_PART);
    static final ObjectKey OBJECT_KEY_B = PlainObjectKey.create(OBJECT_KEY_PREFIX, OBJECT_KEY_B_MAIN_PART);

    @Mock
    ObjectFetcher fetcher;
    @Mock
    InklessFetchMetrics metrics;

    ExecutorService fetchDataExecutor = Executors.newSingleThreadExecutor();
    ExecutorService laggingFetchDataExecutor = Executors.newSingleThreadExecutor();

    ObjectCache cache = new NullCache();
    KeyAlignmentStrategy keyAlignmentStrategy = new FixedBlockAlignment(Integer.MAX_VALUE);
    ByteRange requestRange = new ByteRange(0, Integer.MAX_VALUE);
    Time time = new MockTime();
    Uuid topicId = Uuid.randomUuid();
    TopicIdPartition partition0 = new TopicIdPartition(topicId, 0, "diskless-topic");
    TopicIdPartition partition1 = new TopicIdPartition(topicId, 1, "diskless-topic");

    @AfterEach
    void tearDown() {
        fetchDataExecutor.shutdownNow();
        laggingFetchDataExecutor.shutdownNow();
    }

    // Basic fetch planning logic (no execution)
    @Nested
    class PlanningTests {

        @Test
        public void planEmptyRequest() {
            Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of();
            FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, cache, coordinates);

            List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).isEmpty();
        }

        @Test
        public void planRequestWithEmptyBatches() {
            // Test that a response with Errors.NONE but empty batches list is handled gracefully.
            // This verifies the defensive check in createFetchRequests that handles empty batches.
            // In practice, empty batches won't create any object key groups, so createFetchRequests
            // won't be called, but this test ensures the overall flow handles it correctly.
            Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(), 0, 1) // Empty batches list
            );
            FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, cache, coordinates);

            List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            // Should return empty list since there are no batches to process
            assertThat(result).isEmpty();
        }

        @Test
        public void planSingleRequest() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(), BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_A, requestRange, 20, false)
                )
            );
        }

        @Test
        public void planRequestsForMultipleObjects() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(), BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME)),
                        new BatchInfo(2L, OBJECT_KEY_B.value(), BatchMetadata.of(partition0, 0, 10, 1, 1, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 2)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_A, requestRange, 20, false),
                    new ObjectFetchRequest(OBJECT_KEY_B, requestRange, 21, false)
                )
            );
        }

        @Test
        public void planRequestsForMultiplePartitions() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(), BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(2L, OBJECT_KEY_B.value(), BatchMetadata.of(partition1, 0, 10, 0, 0, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_A, requestRange, 20, false),
                    new ObjectFetchRequest(OBJECT_KEY_B, requestRange, 21, false)
                )
            );
        }

        @Test
        public void planMergedRequestsForSameObject() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(), BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(2L, OBJECT_KEY_A.value(), BatchMetadata.of(partition1, 30, 10, 0, 0, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    // When batches for same object are merged, timestamp is max(20, 21) = 21
                    new ObjectFetchRequest(OBJECT_KEY_A, requestRange, 21, false)
                )
            );
        }

        @Test
        public void planOffsetOutOfRange() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.offsetOutOfRange(0, 1),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_B.value(), BatchMetadata.of(partition1, 0, 10, 0, 0, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_B, requestRange, 21, false)
                )
            );
        }

        @Test
        public void planUnknownTopicOrPartition() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.unknownTopicOrPartition(),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_B.value(), BatchMetadata.of(partition1, 0, 10, 0, 0, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_B, requestRange, 21, false)
                )
            );
        }

        @Test
        public void planUnknownServerError() {
            assertBatchPlan(
                Map.of(
                    partition0, FindBatchResponse.unknownServerError(),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_B.value(), BatchMetadata.of(partition1, 0, 10, 0, 0, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 1)
                ),
                Set.of(
                    new ObjectFetchRequest(OBJECT_KEY_B, requestRange, 21, false)
                )
            );
        }

        @Test
        public void testKeyAlignmentCreatesMultipleFetchRequests() {
            // Test that byte range alignment can split a single batch into multiple fetch requests
            // when the batch spans multiple alignment blocks.

            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 2000, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerHotPathOnly(alignment, cache, coordinates);

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            // Should create 2 fetch requests due to alignment splitting the range
            assertThat(result).hasSize(2);

            // Both requests should be for the same object
            assertThat(result.stream().map(ObjectFetchRequest::objectKey).distinct()).containsExactly(OBJECT_KEY_A);

            // Both should have the same timestamp (since they're from the same batch)
            assertThat(result.stream().map(ObjectFetchRequest::timestamp).distinct()).containsExactly(20L);

            // The byte ranges should be aligned
            final Set<ByteRange> ranges = result.stream().map(ObjectFetchRequest::byteRange).collect(Collectors.toSet());
            // FixedBlockAlignment(1024) should create ranges aligned to 1024-byte blocks
            assertThat(ranges).hasSize(2);
        }

        @Test
        public void testTimestampAggregationUsesMaxValue() {
            // Test that when multiple batches for the same object have different timestamps,
            // the fetch request uses the maximum timestamp value.
            //
            // This is important for hot/cold path decisions - the most recent timestamp
            // should be used to determine if data is "hot" (recent) or "cold" (old).

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 100, TimestampType.CREATE_TIME))
                ), 0, 1),
                partition1, FindBatchResponse.success(List.of(
                    new BatchInfo(2L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition1, 30, 10, 0, 0, 15, 500, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, cache, coordinates);
            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            // Should merge into single request for OBJECT_KEY_A
            assertThat(result).hasSize(1);

            final ObjectFetchRequest request = result.get(0);
            assertThat(request.objectKey()).isEqualTo(OBJECT_KEY_A);
            // Timestamp should be max(100, 500) = 500
            assertThat(request.timestamp()).isEqualTo(500L);
        }
    }

    // Execution Tests - No Lagging Consumer Feature
    // These tests validate core fetch execution with the lagging consumer feature disabled
    @Nested
    class ExecutionWithoutLaggingConsumerFeature {

        @Test
        public void testMultipleAsyncFetchOperations() throws Exception {
            // This test verifies that the FetchPlanner correctly handles multiple batches from different objects
            // within a single fetch request. This scenario occurs when a Kafka consumer fetches from a partition
            // that has records stored across multiple objects in remote storage.
            //
            // What we're testing:
            // 1. Multiple batch coordinates are converted into separate fetch requests (one per object)
            // 2. Each fetch request executes asynchronously (returns CompletableFuture immediately)
            // 3. All futures complete successfully with the correct data
            // 4. Each object is fetched exactly once (not duplicated)
            //
            // Note: Uses single-threaded executors (sequential execution), not concurrent.
            // The test validates async API behavior (non-blocking submission), not parallel execution.
            //
            // Why this matters:
            // - Ensures multiple objects can be fetched through async API
            // - Validates that the async execution model works correctly
            // - Confirms data integrity when handling multiple async operations
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] dataA = "data-for-a".getBytes();
                final byte[] dataB = "data-for-b".getBytes();

                // Mock the fetcher's two-step process: fetch() is called first, then readToByteBuffer()
                // For this test, we only care about the final data returned by readToByteBuffer()
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class)))
                    .thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.fetch(eq(OBJECT_KEY_B), any(ByteRange.class)))
                    .thenReturn(mock(ReadableByteChannel.class));

                // Mock readToByteBuffer to return the test data we want to verify
                // Order matters: first call returns dataA, second call returns dataB
                when(fetcher.readToByteBuffer(any()))
                    .thenReturn(ByteBuffer.wrap(dataA))
                    .thenReturn(ByteBuffer.wrap(dataB));

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME)),
                        new BatchInfo(2L, OBJECT_KEY_B.value(),
                            BatchMetadata.of(partition0, 0, 10, 1, 1, 11, 21, TimestampType.CREATE_TIME))
                    ), 0, 2)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Trigger fetch operations
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();

                // Verify: Should have two requests
                assertThat(requestsWithFutures).hasSize(2);

                // Extract futures and wait for all to complete
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

                // Verify both were fetched
                verify(fetcher).fetch(eq(OBJECT_KEY_A), any(ByteRange.class));
                verify(fetcher).fetch(eq(OBJECT_KEY_B), any(ByteRange.class));

                // Verify correct data for each
                final List<FileExtent> results = futures.stream()
                    .map(f -> {
                        try {
                            return f.get();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .collect(Collectors.toList());

                assertThat(results).hasSize(2);

                // Verify the actual data content matches expected values
                // Note: We use containsExactlyInAnyOrder because the API doesn't guarantee
                // ordering of results (even though this test uses sequential execution).
                assertThat(results)
                    .extracting(FileExtent::data)
                    .containsExactlyInAnyOrder(dataA, dataB);
            }
        }

        @Test
        public void testCacheMiss() throws Exception {
            // Setup: Cache miss scenario - data not in cache, must fetch from remote
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] expectedData = "test-data".getBytes();
                final ByteBuffer byteBuffer = ByteBuffer.wrap(expectedData);

                // Mock the fetcher to return data via ByteBuffer
                when(fetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                    .thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any()))
                    .thenReturn(byteBuffer);

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Trigger the fetch operation
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                // Verify: Should have one future
                assertThat(futures).hasSize(1);

                // Wait for completion and verify the result
                final FileExtent result = futures.get(0).get();
                assertThat(result).isNotNull();
                assertThat(result.data()).isEqualTo(expectedData);

                // Verify remote fetch was called (cache miss)
                verify(fetcher).fetch(any(ObjectKey.class), any(ByteRange.class));

                // Verify the result is now in cache
                final ObjectFetchRequest request = new ObjectFetchRequest(
                    OBJECT_KEY_A, requestRange, 20, false
                );
                final CacheKey cacheKey = request.toCacheKey();
                assertThat(caffeineCache.get(cacheKey)).isNotNull();
            }
        }

        @Test
        public void testCacheHit() throws Exception {
            // Setup: Cache hit scenario - data already in cache
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] expectedData = "cached-data".getBytes();
                final FileExtent cachedFileExtent = new FileExtent().setData(expectedData);

                // Pre-populate the cache
                final ObjectFetchRequest request = new ObjectFetchRequest(
                    OBJECT_KEY_A, requestRange, 20, false
                );
                final CacheKey cacheKey = request.toCacheKey();
                caffeineCache.put(cacheKey, cachedFileExtent);

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Trigger the fetch operation
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                // Verify: Should have one future
                assertThat(futures).hasSize(1);

                // Wait for completion and verify the result comes from cache
                final FileExtent result = futures.get(0).get();
                assertThat(result).isNotNull();
                assertThat(result.data()).isEqualTo(expectedData);

                // Verify remote fetch was NOT called (cache hit)
                verify(fetcher, never()).fetch(any(ObjectKey.class), any(ByteRange.class));

                // Verify throughput metrics: cache hit records bytes out + cache hit, no storage bytes in
                verify(metrics).recordDisklessBytesOut(expectedData.length);
                verify(metrics).recordCacheHitBytes(expectedData.length);
                verify(metrics, never()).recordStorageBytesIn(any(Long.class));
                verify(metrics, never()).recordStorageLaggingBytesIn(any(Long.class));
            }
        }

        @Test
        public void testFetchFailure() throws Exception {
            // Test that fetch failures are properly wrapped and propagated
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {

                // Mock fetcher to throw exception
                when(fetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                    .thenThrow(new RuntimeException("S3 unavailable"));

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Trigger fetch operation
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                // Verify: Should have one future
                assertThat(futures).hasSize(1);

                // Verify exception is wrapped in CompletableFuture
                assertThatThrownBy(() -> futures.get(0).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FileFetchException.class);

                // Verify remote fetch was attempted
                verify(fetcher).fetch(any(ObjectKey.class), any(ByteRange.class));
            }
        }

        @Test
        public void testFailedFetchesAreRetried() throws Exception {
            // Test that when a fetch fails, the error is not cached, and subsequent requests
            // for the same key will retry the fetch operation.
            // This ensures transient errors (network issues, temporary S3 unavailability) don't
            // permanently block access to data.

            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] expectedData = "recovered-data".getBytes();

                // First call fails, second call succeeds
                when(fetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                    .thenThrow(new RuntimeException("Transient S3 error"))
                    .thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any()))
                    .thenReturn(ByteBuffer.wrap(expectedData));

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                // First attempt - should fail
                final FetchPlanner planner1 = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures1 = planner1.get();
                final List<CompletableFuture<FileExtent>> futures1 = requestsWithFutures1.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                assertThatThrownBy(() -> futures1.get(0).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FileFetchException.class);

                // Second attempt - should retry and succeed
                final FetchPlanner planner2 = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures2 = planner2.get();
                final List<CompletableFuture<FileExtent>> futures2 = requestsWithFutures2.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                final FileExtent result = futures2.get(0).get();

                // Verify the second attempt succeeded
                assertThat(result.data()).isEqualTo(expectedData);

                // Verify fetch was called twice (once for failure, once for success)
                verify(fetcher, times(2)).fetch(any(ObjectKey.class), any(ByteRange.class));
            }
        }

        @Test
        public void testConcurrentRequestsToSameKeyFetchOnlyOnce() throws Exception {
            // Test that when multiple requests for the SAME cache key arrive concurrently,
            // the underlying fetch operation is performed only ONCE, and all requesters
            // receive the same result.
            //
            // This validates the cache's deduplication behavior which prevents redundant
            // fetches to object storage when multiple threads/requests need the same data.

            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] expectedData = "shared-data".getBytes();

                // Mock fetcher to return data
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class)))
                    .thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any()))
                    .thenReturn(ByteBuffer.wrap(expectedData));

                // Create coordinates with TWO batches that map to the SAME cache key
                // (same object, same byte range after alignment)
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1),
                    partition1, FindBatchResponse.success(List.of(
                        new BatchInfo(2L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition1, 0, 10, 0, 0, 10, 20, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Both batches will create fetch requests for the same cache key
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                // Should have only 1 future because the cache deduplicates same-key requests
                assertThat(futures).hasSize(1);

                // Wait for completion
                final FileExtent result = futures.get(0).get();

                // Verify data is correct
                assertThat(result.data()).isEqualTo(expectedData);

                // Verify fetch was called **only once** despite multiple requests
                verify(fetcher).fetch(eq(OBJECT_KEY_A), any(ByteRange.class));
            }
        }

        @Test
        public void testMetricsAreRecordedCorrectly() throws Exception {
            // Test that the FetchPlanner records metrics at various stages of the fetch operation.
            // This ensures observability into the system's behavior.

            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] dataA = "data-a".getBytes();
                final byte[] dataB = "data-bb".getBytes();

                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.fetch(eq(OBJECT_KEY_B), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any()))
                    .thenReturn(ByteBuffer.wrap(dataA))
                    .thenReturn(ByteBuffer.wrap(dataB));

                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 5, 20, TimestampType.CREATE_TIME)),
                        new BatchInfo(2L, OBJECT_KEY_B.value(),
                            BatchMetadata.of(partition0, 0, 10, 1, 1, 7, 21, TimestampType.CREATE_TIME))
                    ), 0, 2)
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

                // Verify fetch batch size metric was recorded (2 batches in the response)
                verify(metrics).recordFetchBatchSize(2);

                // Verify fetch objects size metric was recorded (2 unique objects)
                verify(metrics).recordFetchObjectsSize(2);

                // Verify cache entry size metrics were recorded for both fetches
                verify(metrics).cacheEntrySize(dataA.length);
                verify(metrics).cacheEntrySize(dataB.length);

                // Verify fetch plan finished metric was recorded
                verify(metrics).fetchPlanFinished(any(Long.class));
            }
        }

        @Test
        public void testOldDataUsesHotPathWhenLaggingConsumerFeatureDisabled() throws Exception {
            // When lagging consumer feature is disabled (laggingConsumerExecutor = null),
            // ALL data should use the hot path (cache + recentDataExecutor), regardless of data age.
            // This test verifies that old data that would normally use cold path
            // still uses hot path when the feature is disabled.
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] expectedData = "old-data-but-hot-path".getBytes();

                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                // Very old timestamp - would be "lagging" if feature was enabled
                final long veryOldTimestamp = time.milliseconds() - 3600_000L; // 1 hour ago
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, veryOldTimestamp, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                // Feature disabled: laggingConsumerExecutor = null
                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                assertThat(futures).hasSize(1);

                final FileExtent result = futures.get(0).get();
                assertThat(result.data()).isEqualTo(expectedData);

                // Verify HOT path metrics were recorded (not cold path)
                verify(metrics).recordRecentDataRequest();
                verify(metrics, never()).recordLaggingConsumerRequest();
                verify(metrics, never()).recordRateLimitWaitTime(any(Long.class));

                // Verify data was fetched successfully
                verify(fetcher).fetch(eq(OBJECT_KEY_A), any(ByteRange.class));
            }
        }

        @Test
        public void testExecutionWithEmptyBatches() throws Exception {
            // Test that execution path handles empty batches gracefully.
            // This verifies the defensive check in createFetchRequests works correctly
            // and that the full execution flow (planning + execution) handles empty batches.
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                // Response with Errors.NONE but empty batches list
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(), 0, 1) // Empty batches
                );

                final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);

                // Execute: Should return empty list of futures (no batches to fetch)
                final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                // Verify: Should have no futures since there are no batches
                assertThat(futures).isEmpty();

                // Verify no fetch operations were attempted
                verify(fetcher, never()).fetch(any(ObjectKey.class), any(ByteRange.class));

                // Verify metrics were still recorded (batch size = 0)
                verify(metrics).recordFetchBatchSize(0);
            }
        }
    }

    // Lagging Consumer Feature Tests
    // These tests validate the hot/cold path separation when the feature is enabled
    @Nested
    class LaggingConsumerFeatureTests {

        @Nested
        class HotPathTests {

            @Test
            public void recentDataUsesRecentExecutorWithoutRateLimit() throws Exception {
                // Validates hot path: recent data uses recent executor, no rate limiting
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "recent-data".getBytes();
                    final Bucket rateLimiter = Bucket.builder()
                        .addLimit(limit -> limit.capacity(1).refillGreedy(1, java.time.Duration.ofSeconds(1)))
                        .build();

                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long recentTimestamp = time.milliseconds() - 30000L; // 30 seconds ago (recent)
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final long threshold = 60 * 1000L;
                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, rateLimiter
                    );

                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Verify hot path metrics
                    verify(metrics).recordRecentDataRequest();
                    verify(metrics, never()).recordLaggingConsumerRequest();
                    verify(metrics, never()).recordRateLimitWaitTime(any(Long.class));

                    // Verify throughput metrics: cache miss records storage bytes in + bytes out, no cache hit.
                    // recordDisklessBytesOut runs in a thenAccept dependent stage off the awaited future, so
                    // wait for it to avoid racing the executor thread that fires the callback.
                    verify(metrics).recordStorageBytesIn(expectedData.length);
                    verify(metrics, timeout(1000)).recordDisklessBytesOut(expectedData.length);
                    verify(metrics, never()).recordCacheHitBytes(any(Long.class));
                    verify(metrics, never()).recordStorageLaggingBytesIn(any(Long.class));
                }
            }

            @Test
            public void boundaryConditionExactlyAtThreshold() throws Exception {
                // Validates boundary: dataAge == threshold uses hot path
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "boundary-data".getBytes();
                    final long threshold = 60 * 1000L;

                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long exactThresholdTimestamp = time.milliseconds() - threshold;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, exactThresholdTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, null
                    );

                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);
                    futures.get(0).get();

                    // dataAge <= threshold → hot path
                    verify(metrics).recordRecentDataRequest();
                    verify(metrics, never()).recordLaggingConsumerRequest();
                }
            }
        }

        @Nested
        class ColdPathTests {

            @Test
            public void laggingDataUsesLaggingExecutorWithRateLimit() throws Exception {
                // Validates cold path: old data uses lagging executor with rate limiting
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "old-data".getBytes();
                    final Bucket rateLimiter = Bucket.builder()
                        .addLimit(limit -> limit.capacity(10).refillGreedy(10, java.time.Duration.ofSeconds(1)))
                        .build();

                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long oldTimestamp = time.milliseconds() - 120000L; // 2 minutes ago (old)
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final long threshold = 60 * 1000L;
                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, rateLimiter
                    );

                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Verify cold path metrics with rate limiting
                    verify(metrics, never()).recordRecentDataRequest();
                    verify(metrics).recordLaggingConsumerRequest();
                    // Rate limit wait time should be recorded (including zero-wait cases for accurate histogram)
                    verify(metrics).recordRateLimitWaitTime(any(Long.class));

                    // Verify throughput metrics: cold path records lagging storage bytes + bytes out, no hot path
                    verify(metrics).recordStorageLaggingBytesIn(expectedData.length);
                    verify(metrics).recordDisklessBytesOut(expectedData.length);
                    verify(metrics, never()).recordStorageBytesIn(any(Long.class));
                    verify(metrics, never()).recordCacheHitBytes(any(Long.class));
                }
            }

            @Test
            public void laggingDataWithoutRateLimiter() throws Exception {
                // Validates cold path works without rate limiter (optional feature)
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "old-data-no-limit".getBytes();

                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long oldTimestamp = time.milliseconds() - 120000L;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final long threshold = 60 * 1000L;
                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, null // No rate limiter
                    );

                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Verify cold path but no rate limiting metrics
                    verify(metrics, never()).recordRecentDataRequest();
                    verify(metrics).recordLaggingConsumerRequest();
                    verify(metrics, never()).recordRateLimitWaitTime(any(Long.class));
                }
            }

            @Test
            public void fetchFailureInColdPathPropagatesException() throws Exception {
                // Test that fetch failures in the cold path are properly wrapped and propagated
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    // Mock fetcher to throw exception
                    when(fetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                        .thenThrow(new RuntimeException("S3 unavailable"));

                    final long oldTimestamp = time.milliseconds() - 120000L;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final long threshold = 60 * 1000L;
                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, null // No rate limiter
                    );

                    // Execute: Trigger fetch operation via cold path
                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    // Verify exception is wrapped in CompletableFuture
                    assertThatThrownBy(() -> futures.get(0).get())
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(FileFetchException.class);

                    // Verify cold path was used
                    verify(metrics).recordLaggingConsumerRequest();
                    verify(metrics, never()).recordRecentDataRequest();

                    // Verify remote fetch was attempted
                    verify(fetcher).fetch(any(ObjectKey.class), any(ByteRange.class));
                }
            }

            @Test
            public void executorQueueFullThrowsRejectedExecutionException() throws Exception {
                // Test that RejectedExecutionException is thrown when lagging consumer executor queue is full.
                // This validates the AbortPolicy backpressure mechanism.
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    // Create a saturated executor: 1 thread + 1 queue slot, both occupied
                    final CountDownLatch blockLatch = new CountDownLatch(1);
                    final CountDownLatch threadStartedLatch = new CountDownLatch(1);

                    final ExecutorService saturatedExecutor = new ThreadPoolExecutor(
                        1,  // corePoolSize
                        1,  // maximumPoolSize
                        0L, TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(1),  // Queue capacity of 1
                        new InklessThreadFactory("test-saturated-", false),
                        new ThreadPoolExecutor.AbortPolicy()  // Reject when full
                    );

                    try {
                        // Block the single thread
                        saturatedExecutor.submit(() -> {
                            threadStartedLatch.countDown();
                            try {
                                blockLatch.await(); // Block until test completes
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });

                        // Wait for thread to start
                        assertThat(threadStartedLatch.await(2, TimeUnit.SECONDS))
                            .as("Thread should have started").isTrue();

                        // Fill the queue (1 slot) - task will be queued but not execute until thread is free
                        saturatedExecutor.submit(() -> {
                            try {
                                blockLatch.await(); // Block until test completes
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });

                        // Executor is now saturated (thread busy, queue full)

                        // Setup coordinates for old data (triggers cold path)
                        final long oldTimestamp = time.milliseconds() - 120000L;
                        final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                            partition0, FindBatchResponse.success(List.of(
                                new BatchInfo(1L, OBJECT_KEY_A.value(),
                                    BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                            ), 0, 1)
                        );

                        final long threshold = 60 * 1000L;
                        final FetchPlanner planner = new FetchPlanner(
                            time,
                            OBJECT_KEY_CREATOR,
                            keyAlignmentStrategy,
                            caffeineCache,
                            fetcher,
                            fetchDataExecutor,
                            fetcher, // laggingConsumerFetcher
                            threshold,
                            null, // No rate limiter
                            saturatedExecutor, // Saturated executor
                            null, // no hedge scheduler
                            0, // TTFB hedging disabled
                            0, // total-time hedging disabled
                            new ConcurrentHashMap<>(),
                            coordinates,
                            false,
                            FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                            FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                            metrics
                        );

                        // Execute: Cold path returns failed future instead of throwing
                        final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                        // Verify: Got one future
                        assertThat(futures).hasSize(1);

                        // Verify: Future completed exceptionally with RejectedExecutionException
                        assertThat(futures.get(0)).isCompletedExceptionally();
                        assertThatThrownBy(() -> futures.get(0).join())
                            .isInstanceOf(CompletionException.class)
                            .hasCauseInstanceOf(RejectedExecutionException.class);

                        // Verify: Rejection metric was recorded by FetchPlanner.submitSingleRequest()
                        verify(metrics).recordLaggingConsumerRejection();

                        // Verify: Cold path was attempted
                        verify(metrics).recordLaggingConsumerRequest();

                    } finally {
                        // Cleanup: Unblock and shutdown executor
                        blockLatch.countDown();
                        saturatedExecutor.shutdown();
                        saturatedExecutor.awaitTermination(2, TimeUnit.SECONDS);
                    }
                }
            }

            @Test
            public void executorShutdownTrackedAsRejection() throws Exception {
                // Test that RejectedExecutionException (from executor shutdown) is tracked as rejection.
                // This validates that shutdown scenarios are properly monitored.
                // Note: This tests shutdown behavior, which is different from queue saturation
                // (tested in executorQueueFullThrowsRejectedExecutionException).
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    // Create an executor that we'll shut down
                    final ExecutorService shutdownExecutor = new ThreadPoolExecutor(
                        1,  // corePoolSize
                        1,  // maximumPoolSize
                        0L, TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(10),
                        new InklessThreadFactory("test-shutdown-", false),
                        new ThreadPoolExecutor.AbortPolicy()
                    );

                    // Shutdown immediately to cause rejection
                    shutdownExecutor.shutdown();

                    // Setup coordinates for old data (triggers cold path)
                    final long oldTimestamp = time.milliseconds() - 120000L;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    final long threshold = 60 * 1000L;
                    final FetchPlanner planner = new FetchPlanner(
                        time,
                        OBJECT_KEY_CREATOR,
                        keyAlignmentStrategy,
                        caffeineCache,
                        fetcher,
                        fetchDataExecutor,
                        fetcher, // laggingConsumerFetcher
                        threshold,
                        null, // No rate limiter
                        shutdownExecutor, // Shutdown executor
                        null, // no hedge scheduler
                        0, // TTFB hedging disabled
                        0, // total-time hedging disabled
                        new ConcurrentHashMap<>(),
                        coordinates,
                        false,
                        FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                        FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                        metrics
                    );

                    // Execute: Cold path returns failed future instead of throwing
                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                    // Verify: Got one future
                    assertThat(futures).hasSize(1);

                    // Verify: Future completed exceptionally with RejectedExecutionException
                    assertThat(futures.get(0)).isCompletedExceptionally();
                    assertThatThrownBy(() -> futures.get(0).join())
                        .isInstanceOf(CompletionException.class)
                        .hasCauseInstanceOf(RejectedExecutionException.class);

                    // Verify: Rejection metric was recorded
                    verify(metrics).recordLaggingConsumerRejection();

                    // Cleanup
                    shutdownExecutor.awaitTermination(1, TimeUnit.SECONDS);
                }
            }
        }

        @Nested
        class MixedWorkloadTests {

            @Test
            public void multipleRequestsMixedHotAndColdPaths() throws Exception {
                // Validates path selection is per-request: some hot, some cold
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] recentData = "recent".getBytes();
                    final byte[] oldData = "old".getBytes();
                    final long threshold = 60 * 1000L;

                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.fetch(eq(OBJECT_KEY_B), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any()))
                        .thenReturn(ByteBuffer.wrap(recentData))
                        .thenReturn(ByteBuffer.wrap(oldData));

                    final long recentTimestamp = time.milliseconds() - 30000L; // 30s ago (recent)
                    final long oldTimestamp = time.milliseconds() - 120000L;  // 2min ago (old)

                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME)),
                            new BatchInfo(2L, OBJECT_KEY_B.value(),
                                BatchMetadata.of(partition0, 0, 10, 1, 1, 11, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 2)
                    );

                    final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                        keyAlignmentStrategy, caffeineCache, coordinates,
                        threshold, laggingFetchDataExecutor, null
                    );

                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(2);
                    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

                    // One request on each path
                    verify(metrics).recordRecentDataRequest();
                    verify(metrics).recordLaggingConsumerRequest();

                    // Provenance travels with each request, so consumers of the result do not re-derive it
                    assertThat(requestsWithFutures)
                        .extracting(r -> r.request().objectKey(), FetchPlanner.FetchRequestWithFuture::cacheBypassing)
                        .containsExactlyInAnyOrder(
                            tuple(OBJECT_KEY_A, false),
                            tuple(OBJECT_KEY_B, true));
                }
            }

            @Test
            public void hotAndColdPathsExecuteConcurrently() throws Exception {
                // Validates that hot and cold paths execute concurrently on separate executors.
                // This ensures thread pool isolation works correctly and both paths can make progress
                // simultaneously without blocking each other.
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] recentData = "recent-concurrent".getBytes();
                    final byte[] oldData = "old-concurrent".getBytes();
                    final long threshold = 60 * 1000L;

                    // Use separate executors with multiple threads to verify concurrency
                    final ExecutorService hotExecutor = Executors.newFixedThreadPool(2);
                    final ExecutorService coldExecutor = Executors.newFixedThreadPool(2);

                    try {
                        when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                        when(fetcher.fetch(eq(OBJECT_KEY_B), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                        when(fetcher.readToByteBuffer(any()))
                            .thenReturn(ByteBuffer.wrap(recentData))
                            .thenReturn(ByteBuffer.wrap(oldData));

                        final long recentTimestamp = time.milliseconds() - 30000L; // 30s ago (recent)
                        final long oldTimestamp = time.milliseconds() - 120000L;  // 2min ago (old)

                        final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                            partition0, FindBatchResponse.success(List.of(
                                new BatchInfo(1L, OBJECT_KEY_A.value(),
                                    BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME)),
                                new BatchInfo(2L, OBJECT_KEY_B.value(),
                                    BatchMetadata.of(partition1, 0, 10, 0, 0, 11, oldTimestamp, TimestampType.CREATE_TIME))
                            ), 0, 2)
                        );

                        final FetchPlanner planner = new FetchPlanner(
                            time,
                            OBJECT_KEY_CREATOR,
                            keyAlignmentStrategy,
                            caffeineCache,
                            fetcher,
                            hotExecutor, // Hot path executor
                            fetcher, // laggingConsumerFetcher
                            threshold,
                            null, // No rate limiter
                            coldExecutor, // Cold path executor
                            null, // no hedge scheduler
                            0, // TTFB hedging disabled
                            0, // total-time hedging disabled
                            new ConcurrentHashMap<>(),
                            coordinates,
                            false,
                            FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                            FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                            metrics
                        );

                        // Execute both paths concurrently
                        final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                        assertThat(futures).hasSize(2);

                        // Both should complete successfully
                        final List<FileExtent> results = futures.stream()
                            .map(f -> {
                                try {
                                    return f.get();
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            })
                            .collect(Collectors.toList());

                        assertThat(results).hasSize(2);
                        assertThat(results)
                            .extracting(FileExtent::data)
                            .containsExactlyInAnyOrder(recentData, oldData);

                        // Verify both paths were used
                        verify(metrics).recordRecentDataRequest();
                        verify(metrics).recordLaggingConsumerRequest();
                    } finally {
                        hotExecutor.shutdown();
                        coldExecutor.shutdown();
                        hotExecutor.awaitTermination(2, TimeUnit.SECONDS);
                        coldExecutor.awaitTermination(2, TimeUnit.SECONDS);
                    }
                }
            }
        }

        @Nested
        class FeatureToggleTests {

            @Test
            public void allRequestsUseRecentPathWhenFeatureDisabled() throws Exception {
                // Validates: laggingConsumerExecutor = null → feature disabled, all use hot path
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "all-recent".getBytes();
                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long oldTimestamp = time.milliseconds() - 120000L; // Would be lagging if feature enabled
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    // Pass null for laggingConsumerExecutor to disable feature
                    final FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, caffeineCache, coordinates);
                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Even with old timestamp, uses hot path
                    verify(metrics).recordRecentDataRequest();
                    verify(metrics, never()).recordLaggingConsumerRequest();
                }
            }

            @Test
            public void rateLimiterCanBeDisabledIndependently() throws Exception {
                // Validates: rateLimiter = null → cold path without rate limiting
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "cold-no-limit".getBytes();
                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long oldTimestamp = time.milliseconds() - 120000L;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    // Executor enabled, but no rate limiter
                    final FetchPlanner planner = createFetchPlannerWithLaggingConsumerFeature(keyAlignmentStrategy, caffeineCache, coordinates, laggingFetchDataExecutor, null);
                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Uses cold path but no rate limiting
                    verify(metrics, never()).recordRecentDataRequest();
                    verify(metrics).recordLaggingConsumerRequest();
                    verify(metrics, never()).recordRateLimitWaitTime(any(Long.class));
                }
            }

            @Test
            public void bothFeaturesCanBeEnabled() throws Exception {
                // Validates: both executor and rate limiter enabled → full cold path
                try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                    final byte[] expectedData = "cold-with-limit".getBytes();
                    final Bucket rateLimiter = Bucket.builder()
                        .addLimit(limit -> limit.capacity(10).refillGreedy(10, java.time.Duration.ofSeconds(1)))
                        .build();
                    when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                    when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(expectedData));

                    final long oldTimestamp = time.milliseconds() - 120000L;
                    final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                        partition0, FindBatchResponse.success(List.of(
                            new BatchInfo(1L, OBJECT_KEY_A.value(),
                                BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                        ), 0, 1)
                    );

                    // Both features enabled
                    final FetchPlanner planner = createFetchPlannerWithLaggingConsumerFeature(keyAlignmentStrategy, caffeineCache, coordinates, laggingFetchDataExecutor, rateLimiter);
                    final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures = planner.get();
                final List<CompletableFuture<FileExtent>> futures = requestsWithFutures.stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                    assertThat(futures).hasSize(1);

                    final FileExtent result = futures.get(0).get();
                    assertThat(result.data()).isEqualTo(expectedData);

                    // Full cold path with rate limiting
                    verify(metrics, never()).recordRecentDataRequest();
                    verify(metrics).recordLaggingConsumerRequest();
                    verify(metrics).recordRateLimitWaitTime(any(Long.class));
                }
            }
        }
    }

    // Cold-path planning tests: verify range strategy selection (alignment vs coalescing)
    @Nested
    class ColdPathPlanningTests {

        final long threshold = 60 * 1000L;

        @Test
        public void coldPathUsesExactRangesInsteadOfAlignedBlocks() {
            // A small batch (offset=100, size=50) on the cold path should produce
            // an exact range [100, 150) instead of a 1024-byte aligned block [0, 1024).
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long oldTimestamp = time.milliseconds() - 120_000L; // 2 min ago

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                alignment, cache, coordinates, threshold, laggingFetchDataExecutor, null
            );

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(1);
            assertThat(result.get(0).byteRange()).isEqualTo(new ByteRange(100, 50));
            assertThat(result.get(0).lagging()).isTrue();
        }

        @Test
        public void hotPathStillUsesAlignedRanges() {
            // A recent batch should still be aligned to block boundaries.
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long recentTimestamp = time.milliseconds() - 10_000L; // 10s ago

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                alignment, cache, coordinates, threshold, laggingFetchDataExecutor, null
            );

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(1);
            // Aligned to 1024-byte block: offset=100 falls in block 0 → [0, 1024)
            assertThat(result.get(0).byteRange()).isEqualTo(new ByteRange(0, 1024));
            assertThat(result.get(0).lagging()).isFalse();
        }

        @Test
        public void coldPathCoalescesAdjacentBatchesFromSameObject() {
            // Two adjacent batches [100, 50) and [150, 50) on cold path should merge to [100, 100).
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long oldTimestamp = time.milliseconds() - 120_000L;

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1),
                partition1, FindBatchResponse.success(List.of(
                    new BatchInfo(2L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition1, 150, 50, 0, 0, 11, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                alignment, cache, coordinates, threshold, laggingFetchDataExecutor, null
            );

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(1);
            assertThat(result.get(0).byteRange()).isEqualTo(new ByteRange(100, 100));
        }

        @Test
        public void coldPathMergesNonAdjacentBatchesIntoBoundingRange() {
            // Two batches with a gap: [100, 50) and [500, 50) should merge into bounding range [100, 450).
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long oldTimestamp = time.milliseconds() - 120_000L;

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1),
                partition1, FindBatchResponse.success(List.of(
                    new BatchInfo(2L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition1, 500, 50, 0, 0, 11, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                alignment, cache, coordinates, threshold, laggingFetchDataExecutor, null
            );

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(1);
            assertThat(result.get(0).byteRange()).isEqualTo(new ByteRange(100, 450));
        }

        @Test
        public void featureDisabledAlwaysUsesAlignmentEvenForOldData() {
            // With null executor (feature disabled), old data should still use alignment.
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long oldTimestamp = time.milliseconds() - 120_000L;

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            // Feature disabled: null executor
            final FetchPlanner planner = createFetchPlannerHotPathOnly(alignment, cache, coordinates);

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(1);
            // Should be aligned to block boundary, not exact range
            assertThat(result.get(0).byteRange()).isEqualTo(new ByteRange(0, 1024));
            // Feature disabled → always hot path
            assertThat(result.get(0).lagging()).isFalse();
        }

        @Test
        public void mixedObjectsHotGetAlignedColdGetExact() {
            // Object A is recent (hot) → aligned ranges.
            // Object B is old (cold) → bounding range.
            final KeyAlignmentStrategy alignment = new FixedBlockAlignment(1024);
            final long recentTimestamp = time.milliseconds() - 10_000L;
            final long oldTimestamp = time.milliseconds() - 120_000L;

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 100, 50, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME)),
                    new BatchInfo(2L, OBJECT_KEY_B.value(),
                        BatchMetadata.of(partition0, 200, 30, 1, 1, 11, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 2)
            );

            final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                alignment, cache, coordinates, threshold, laggingFetchDataExecutor, null
            );

            final List<ObjectFetchRequest> result = planner.planJobs(coordinates);

            assertThat(result).hasSize(2);

            final ObjectFetchRequest hotRequest = result.stream()
                .filter(r -> r.objectKey().equals(OBJECT_KEY_A))
                .findFirst().orElseThrow();
            final ObjectFetchRequest coldRequest = result.stream()
                .filter(r -> r.objectKey().equals(OBJECT_KEY_B))
                .findFirst().orElseThrow();

            // Hot: aligned to 1024-byte block, routed to hot path
            assertThat(hotRequest.byteRange()).isEqualTo(new ByteRange(0, 1024));
            assertThat(hotRequest.lagging()).isFalse();
            // Cold: exact range, routed to cold path
            assertThat(coldRequest.byteRange()).isEqualTo(new ByteRange(200, 30));
            assertThat(coldRequest.lagging()).isTrue();
        }
    }

    /**
     * Creates a FetchPlanner with full control over all parameters.
     * Use when testing specific threshold values or custom configurations.
     */
    private FetchPlanner createFetchPlannerWithCustomThreshold(
        KeyAlignmentStrategy keyAlignmentStrategy,
        ObjectCache cache,
        Map<TopicIdPartition, FindBatchResponse> batchCoordinatesFuture,
        long thresholdMs,
        ExecutorService laggingConsumerExecutor,
        Bucket rateLimiter
    ) {
        return new FetchPlanner(
            time,
            FetchPlannerTest.OBJECT_KEY_CREATOR,
            keyAlignmentStrategy,
            cache,
            fetcher,
            fetchDataExecutor,
            fetcher,
            thresholdMs,
            rateLimiter,
            laggingConsumerExecutor,
            null, // no hedge scheduler
            0, // TTFB hedging disabled
            0, // total-time hedging disabled
            new ConcurrentHashMap<>(),
            batchCoordinatesFuture,
            false,
            FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
            FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
            metrics
        );
    }

    /**
     * Creates a FetchPlanner with lagging consumer feature enabled (default 60s threshold).
     * Use for testing hot/cold path separation with standard threshold.
     */
    private FetchPlanner createFetchPlannerWithLaggingConsumerFeature(
        KeyAlignmentStrategy keyAlignmentStrategy,
        ObjectCache cache,
        Map<TopicIdPartition, FindBatchResponse> batchCoordinatesFuture,
        ExecutorService laggingConsumerExecutor,
        Bucket rateLimiter
    ) {
        return createFetchPlannerWithCustomThreshold(
            keyAlignmentStrategy, cache, batchCoordinatesFuture,
            60 * 1000L, laggingConsumerExecutor, rateLimiter
        );
    }

    /**
     * Creates a FetchPlanner with lagging consumer feature DISABLED (hot path only).
     * Use for testing basic fetch functionality without hot/cold path separation.
     */
    private FetchPlanner createFetchPlannerHotPathOnly(
        KeyAlignmentStrategy keyAlignmentStrategy,
        ObjectCache cache,
        Map<TopicIdPartition, FindBatchResponse> batchCoordinatesFuture
    ) {
        return createFetchPlannerWithCustomThreshold(
            keyAlignmentStrategy, cache, batchCoordinatesFuture,
            60 * 1000L, null, null
        );
    }

    private void assertBatchPlan(Map<TopicIdPartition, FindBatchResponse> coordinates, Set<ObjectFetchRequest> expectedJobs) {
        FetchPlanner planner = createFetchPlannerHotPathOnly(keyAlignmentStrategy, cache, coordinates);
        List<ObjectFetchRequest> actualJobs = planner.planJobs(coordinates);
        assertThat(new HashSet<>(actualJobs)).isEqualTo(expectedJobs);
    }

    @Nested
    class HedgingTests {
        private final long hedgeThresholdMs = 50;
        private final java.util.concurrent.ScheduledExecutorService hedgeScheduler =
            Executors.newSingleThreadScheduledExecutor(new InklessThreadFactory("test-hedge-", true));
        private final ConcurrentHashMap<CompletableFuture<?>, AtomicBoolean> hedgeGuards = new ConcurrentHashMap<>();

        @AfterEach
        void shutdownHedgeScheduler() {
            hedgeScheduler.shutdownNow();
        }

        private FetchPlanner createHedgingPlanner(
            ObjectCache cache,
            Map<TopicIdPartition, FindBatchResponse> coordinates
        ) {
            return new FetchPlanner(
                time,
                OBJECT_KEY_CREATOR,
                keyAlignmentStrategy,
                cache,
                fetcher,
                fetchDataExecutor,
                fetcher,
                60 * 1000L,
                null, // no rate limiter
                laggingFetchDataExecutor,
                hedgeScheduler,
                0, // TTFB hedging disabled by default
                hedgeThresholdMs,
                hedgeGuards,
                coordinates,
                false,
                FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                metrics
            );
        }

        @Test
        void hedgeNotTriggeredWhenDisabled() throws Exception {
            // Setup: hedging disabled (null scheduler, threshold=0)
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(new byte[]{1, 2, 3}));

            // Use planner WITHOUT hedging
            final FetchPlanner planner = createFetchPlannerHotPathOnly(
                keyAlignmentStrategy, new NullCache(), coordinates);

            final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
            assertThat(results).hasSize(1);

            final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
            assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

            // No hedge metrics should be recorded
            verify(metrics, never()).recordHedgeRequest();
            verify(metrics, never()).recordHedgeTtfbTriggered();
            verify(metrics, never()).recordHedgeTotalTimeTriggered();
            verify(metrics, never()).recordHedgeWon();
        }

        @Test
        void hedgeTriggeredWhenPrimaryIsSlow() throws Exception {
            // Setup: primary fetch blocks, hedge should fire and win
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch hedgeStarted = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks until released; hedge signals start then returns immediately
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> {
                    hedgeStarted.countDown();
                    return ByteBuffer.wrap(data);
                });

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    multiExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    0, // TTFB hedging disabled
                    hedgeThresholdMs,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start blocking
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Wait for hedge to actually start (deterministic sync, no timing dependency)
                assertThat(hedgeStarted.await(5, TimeUnit.SECONDS)).isTrue();

                // The result should complete via hedge (it returned immediately)
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge metrics should be recorded (total-time triggered since TTFB is disabled)
                verify(metrics).recordHedgeRequest();
                verify(metrics).recordHedgeTotalTimeTriggered();
                verify(metrics, never()).recordHedgeTtfbTriggered();
                verify(metrics, timeout(1000)).recordHedgeWon();
            } finally {
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void primaryWinsBeforeHedge() throws Exception {
            // Setup: primary returns fast, before hedge threshold
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(new byte[]{1, 2, 3}));

            final FetchPlanner planner = createHedgingPlanner(new NullCache(), coordinates);
            final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
            assertThat(results).hasSize(1);

            final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
            assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

            // Primary completed before hedge fired, so no hedge metrics
            verify(metrics, never()).recordHedgeRequest();
            verify(metrics, never()).recordHedgeTtfbTriggered();
            verify(metrics, never()).recordHedgeTotalTimeTriggered();
            verify(metrics, never()).recordHedgeWon();
        }

        @Test
        void hedgeRejectedWhenExecutorFull() throws Exception {
            // Setup: saturated executor, hedge submission should fail gracefully
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch primaryRelease = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenAnswer(invocation -> {
                primaryBlocked.countDown();
                primaryRelease.await(10, TimeUnit.SECONDS);
                return ByteBuffer.wrap(data);
            });

            // 1 thread + SynchronousQueue (zero capacity): primary occupies the sole thread,
            // so the hedge submission is guaranteed to be rejected (SynchronousQueue.offer fails
            // when no thread is waiting to take, and max pool size is already reached).
            final ExecutorService tinyExecutor = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                new ThreadPoolExecutor.AbortPolicy()
            );

            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    tinyExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    0, // TTFB hedging disabled
                    hedgeThresholdMs,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Hedge fires (recordHedgeRequest) but submission to executor is rejected
                verify(metrics, timeout(5000)).recordHedgeRequest();

                // Release primary so it can complete
                primaryRelease.countDown();

                // Should still get a result from the primary
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge was never submitted successfully, so no hedgeWon
                verify(metrics, never()).recordHedgeWon();
            } finally {
                primaryRelease.countDown();
                tinyExecutor.shutdownNow();
            }
        }

        @Test
        void primaryFailsFastErrorPropagatesBeforeHedge() throws Exception {
            // Setup: primary throws immediately — error propagates before hedge threshold
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final byte[] data = {1, 2, 3};

            // Primary fails immediately — error propagates before hedge threshold elapses
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenThrow(new RuntimeException("primary storage error"))
                .thenReturn(ByteBuffer.wrap(data));

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    multiExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    0, // TTFB hedging disabled
                    hedgeThresholdMs,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Primary fails fast, result future should complete exceptionally
                // (primary error propagates before hedge can fire)
                assertThatThrownBy(() -> results.get(0).future().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FileFetchException.class);
            } finally {
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void bothFailPrimaryErrorPropagates() throws Exception {
            // Setup: both primary and hedge fail — primary is slow enough for hedge to fire,
            // but both throw. Primary error should propagate.
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch hedgeStarted = new CountDownLatch(1);
            final CountDownLatch primaryRelease = new CountDownLatch(1);

            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    // Primary: block until released by test (after hedge fires), then fail
                    primaryBlocked.countDown();
                    primaryRelease.await(10, TimeUnit.SECONDS);
                    throw new RuntimeException("primary storage error");
                })
                .thenAnswer(invocation -> {
                    hedgeStarted.countDown();
                    throw new RuntimeException("hedge storage error");
                });

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    multiExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    0, // TTFB hedging disabled
                    hedgeThresholdMs,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Wait for hedge to actually start, then release primary
                assertThat(hedgeStarted.await(5, TimeUnit.SECONDS)).isTrue();
                primaryRelease.countDown();

                // Both fail — primary error should propagate
                assertThatThrownBy(() -> results.get(0).future().get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FileFetchException.class);

                // Hedge did not win (it also failed)
                verify(metrics, never()).recordHedgeWon();
            } finally {
                primaryRelease.countDown();
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void hedgeTriggeredOnColdPath() throws Exception {
            // Verify hedging works on the cold (lagging consumer) path, not just hot path.
            // Cold path is triggered when batch timestamp is older than the threshold.
            final long oldTimestamp = time.milliseconds() - 120_000L; // 2 minutes ago, well past 60s threshold
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks until released; hedge returns immediately
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> ByteBuffer.wrap(data));

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    fetchDataExecutor, // hot path executor (not used for this request)
                    fetcher,
                    60 * 1000L, // lagging threshold
                    null, // no rate limiter
                    multiExecutor, // cold path executor
                    hedgeScheduler,
                    0, // TTFB hedging disabled
                    hedgeThresholdMs,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start blocking
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // The result should complete via hedge (after threshold)
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge metrics should be recorded (total-time triggered)
                verify(metrics).recordHedgeRequest();
                verify(metrics).recordHedgeTotalTimeTriggered();
                verify(metrics, never()).recordHedgeTtfbTriggered();
                verify(metrics, timeout(1000)).recordHedgeWon();
            } finally {
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void hedgeTriggeredByTtfbThreshold() throws Exception {
            // Setup: primary fetch blocks before receiving first byte,
            // TTFB threshold fires hedge while total-time threshold is set much higher.
            final long recentTimestamp = time.milliseconds();
            final long ttfbThreshold = 30; // short TTFB threshold
            final long totalTimeThreshold = 10_000; // long total-time threshold (won't fire)

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch hedgeStarted = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks until released; hedge signals start then returns immediately
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> {
                    hedgeStarted.countDown();
                    return ByteBuffer.wrap(data);
                });

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    multiExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    ttfbThreshold,
                    totalTimeThreshold,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start blocking
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Wait for hedge to actually start (deterministic sync)
                assertThat(hedgeStarted.await(5, TimeUnit.SECONDS)).isTrue();

                // TTFB threshold fires hedge (primary hasn't received first byte)
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge was triggered by TTFB threshold and won
                verify(metrics).recordHedgeRequest();
                verify(metrics).recordHedgeTtfbTriggered();
                verify(metrics, never()).recordHedgeTotalTimeTriggered();
                verify(metrics, timeout(1000)).recordHedgeWon();
            } finally {
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void ttfbHedgeNotTriggeredWhenFirstByteArrived() throws Exception {
            // Setup: primary receives first byte quickly (before TTFB threshold),
            // but transfer is slow. TTFB hedge should NOT fire.
            final long recentTimestamp = time.milliseconds();
            final long ttfbThreshold = 30;
            final long totalTimeThreshold = 10_000; // won't fire either

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final byte[] data = {1, 2, 3};

            // Primary returns quickly (first byte arrives before TTFB threshold)
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

            final FetchPlanner planner = new FetchPlanner(
                time,
                OBJECT_KEY_CREATOR,
                keyAlignmentStrategy,
                new NullCache(),
                fetcher,
                fetchDataExecutor,
                fetcher,
                60 * 1000L,
                null,
                laggingFetchDataExecutor,
                hedgeScheduler,
                ttfbThreshold,
                totalTimeThreshold,
                hedgeGuards,
                coordinates,
                false,
                FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                metrics
            );

            final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
            assertThat(results).hasSize(1);

            final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
            assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

            // No hedge should have fired — primary completed before any threshold
            verify(metrics, never()).recordHedgeRequest();
            verify(metrics, never()).recordHedgeWon();
        }

        @Test
        void totalTimeHedgeFiresWhenTtfbDisabled() throws Exception {
            // Setup: TTFB hedging disabled, only total-time threshold configured.
            // Verifies total-time trigger metric is recorded correctly.
            final long recentTimestamp = time.milliseconds();
            final long ttfbThreshold = 0;          // TTFB disabled
            final long totalTimeThreshold = 60;    // total-time threshold — will fire

            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks until released; hedge returns immediately
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> ByteBuffer.wrap(data));

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    multiExecutor,
                    fetcher,
                    60 * 1000L,
                    null,
                    laggingFetchDataExecutor,
                    hedgeScheduler,
                    ttfbThreshold,
                    totalTimeThreshold,
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start blocking
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Total-time threshold fires hedge
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge was triggered by total-time and won
                verify(metrics).recordHedgeRequest();
                verify(metrics).recordHedgeTotalTimeTriggered();
                verify(metrics, never()).recordHedgeTtfbTriggered();
                verify(metrics, timeout(1000)).recordHedgeWon();
            } finally {
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void concurrentCallersOnSameKeyDedupToOneHedge() throws Exception {
            // Scenario: multiple consumers reading the same partition/offset range concurrently
            // (e.g., consumer group rebalance, or multiple groups on the same topic). Each consumer's
            // Reader.fetch() creates a FetchPlanner that hits the same cache key. CaffeineCache deduplicates
            // the load — all callers share the same primary future. With per-key hedge dedup (hedgeGuards),
            // all callers sharing the same primary share one hedgeFired guard — at most one hedge fires,
            // preventing hedge storms under high fan-out.
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch hedgeStarted = new CountDownLatch(1);
            final CountDownLatch releaseHedges = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks; hedge signals start then blocks until released.
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    // Primary: block until test releases
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> {
                    // Hedge: signal start, then block until released
                    hedgeStarted.countDown();
                    releaseHedges.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                });

            // CaffeineCache deduplicates: both planners get the same future for the same key
            final CaffeineCache cache = new CaffeineCache(100, 0, 60, -1);
            final ExecutorService multiExecutor = Executors.newFixedThreadPool(4);
            try {
                // Two planners sharing the same cache and metrics — simulates two concurrent Reader.fetch() calls
                final FetchPlanner planner1 = new FetchPlanner(
                    time, OBJECT_KEY_CREATOR, keyAlignmentStrategy, cache, fetcher,
                    multiExecutor, fetcher, 60 * 1000L, null, laggingFetchDataExecutor,
                    hedgeScheduler, 0, hedgeThresholdMs, hedgeGuards, coordinates, false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, FetchPlanner.UNBOUNDED_LAGGING_OBJECTS, metrics
                );
                final FetchPlanner planner2 = new FetchPlanner(
                    time, OBJECT_KEY_CREATOR, keyAlignmentStrategy, cache, fetcher,
                    multiExecutor, fetcher, 60 * 1000L, null, laggingFetchDataExecutor,
                    hedgeScheduler, 0, hedgeThresholdMs, hedgeGuards, coordinates, false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, FetchPlanner.UNBOUNDED_LAGGING_OBJECTS, metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results1 = planner1.get();
                final List<FetchPlanner.FetchRequestWithFuture> results2 = planner2.get();

                // Both should get futures for the same request
                assertThat(results1).hasSize(1);
                assertThat(results2).hasSize(1);

                // Both share the same underlying future (cache dedup)
                assertThat(results1.get(0).future()).isSameAs(results2.get(0).future());

                // Wait for primary to block
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Wait for hedge to actually start (deterministic sync)
                assertThat(hedgeStarted.await(5, TimeUnit.SECONDS)).isTrue();

                // Per-key dedup: only one hedge fires despite two callers (shared hedgeFired guard)
                verify(metrics, times(1)).recordHedgeRequest();

                // Release both: Caffeine's AsyncCache manages its own future, so external complete()
                // doesn't resolve it — the primary load function must finish for the future to complete.
                releaseHedges.countDown();
                releasePrimary.countDown();

                // The shared future resolves correctly
                final FileExtent result = results1.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Key assertion: only ONE hedge fired (dedup), not two
                verify(metrics, times(1)).recordHedgeTotalTimeTriggered();
            } finally {
                releaseHedges.countDown();
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
                cache.close();
            }
        }

        @Test
        void hedgeNotTriggeredDuringRateLimitWait() throws Exception {
            // Scenario: Cold path with rate limiting. The rate limiter blocks the primary for longer
            // than the hedge threshold. With deferred timer scheduling, hedge timers only start after
            // rate limiting completes — so no hedge fires when the fetch itself is fast.
            final long oldTimestamp = time.milliseconds() - 120_000L; // 2 minutes ago, well past 60s threshold
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final byte[] data = {1, 2, 3};
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

            // Rate limiter with 0 initial tokens and slow refill (~200ms for first token).
            // hedgeThresholdMs = 50ms. Without deferred scheduling, the hedge would fire at ~50ms
            // while the primary waits for the rate limit token. With deferral, timers start at ~200ms
            // (after rate limit releases), and the fetch completes instantly — no hedge fires.
            final Bucket rateLimiter = Bucket.builder()
                .addLimit(limit -> limit.capacity(1).refillGreedy(1, java.time.Duration.ofMillis(200))
                    .initialTokens(0))
                .build();

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    fetchDataExecutor,  // hot path executor (not used)
                    fetcher,
                    60 * 1000L,         // lagging threshold
                    rateLimiter,        // rate limiter that blocks ~200ms
                    multiExecutor,      // cold path executor
                    hedgeScheduler,
                    0,                  // TTFB hedging disabled
                    hedgeThresholdMs,   // 50ms total-time threshold
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Primary should complete successfully (after ~200ms rate limit wait + instant fetch)
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                // Hedge should NOT have fired: timers deferred until after rate limiting,
                // fetch completed instantly after that, so threshold was never exceeded.
                verify(metrics, never()).recordHedgeRequest();
                verify(metrics, never()).recordHedgeTotalTimeTriggered();
                verify(metrics, never()).recordHedgeWon();

                // Confirm it went through the cold path with rate limiting
                verify(metrics).recordLaggingConsumerRequest();
                verify(metrics).recordRateLimitWaitTime(any(Long.class));
            } finally {
                multiExecutor.shutdownNow();
            }
        }

        @Test
        void hedgeStillFiresWhenFetchIsSlowAfterRateLimit() throws Exception {
            // Verify: after rate limiting completes, if the actual fetch is slow,
            // the hedge still fires correctly.
            final long oldTimestamp = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final byte[] data = {1, 2, 3};

            // Primary blocks after rate limit; hedge returns immediately
            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    releasePrimary.await(10, TimeUnit.SECONDS);
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> ByteBuffer.wrap(data));

            // Generous rate limiter (won't block significantly)
            final Bucket rateLimiter = Bucket.builder()
                .addLimit(limit -> limit.capacity(10).refillGreedy(10, java.time.Duration.ofSeconds(1)))
                .build();

            final ExecutorService multiExecutor = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    fetchDataExecutor,
                    fetcher,
                    60 * 1000L,
                    rateLimiter,        // non-blocking rate limiter
                    multiExecutor,
                    hedgeScheduler,
                    0,                  // TTFB disabled
                    hedgeThresholdMs,   // 50ms total-time threshold
                    hedgeGuards,
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(results).hasSize(1);

                // Wait for primary to start the actual fetch (past rate limiting)
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();

                // Hedge fires after threshold and wins
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.object()).isEqualTo(OBJECT_KEY_A.value());

                verify(metrics).recordHedgeRequest();
                verify(metrics).recordHedgeTotalTimeTriggered();
                verify(metrics, timeout(1000)).recordHedgeWon();
            } finally {
                releasePrimary.countDown();
                multiExecutor.shutdownNow();
            }
        }
    }

    @Nested
    class ConsolidationFetchTests {

        @Test
        public void cacheHitOnInFlightFetchJoinsExistingFuture() throws Exception {
            // When a regular consumer is loading a key, cache.get() blocks briefly (future.join()).
            // The consolidation planner must wait for and reuse that result rather than issuing
            // a second cold fetch.
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] data = "in-flight-data".getBytes();
                final CountDownLatch fetchStarted = new CountDownLatch(1);
                final CountDownLatch releaseFetch = new CountDownLatch(1);
                final long recentTimestamp = time.milliseconds();
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                // Regular fetcher: blocks until releaseFetch, signalling fetchStarted when it begins.
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenAnswer(inv -> {
                    fetchStarted.countDown();
                    assertThat(releaseFetch.await(5, TimeUnit.SECONDS)).isTrue();
                    return mock(ReadableByteChannel.class);
                });
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                final FetchPlanner regularPlanner = createFetchPlannerWithCustomThreshold(
                    keyAlignmentStrategy, caffeineCache, coordinates,
                    60 * 1000L, laggingFetchDataExecutor, null
                );
                final FetchPlanner consolidationPlanner = createConsolidationFetchPlanner(
                    caffeineCache, coordinates
                );

                // Start the regular (hot-path) fetch — it will block inside fetcher.fetch().
                final List<FetchPlanner.FetchRequestWithFuture> regularResults = regularPlanner.get();
                assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();

                // The in-flight future is now in cache. Run consolidation in a background thread
                // so we can observe it blocking on future.join() inside cache.get().
                final CompletableFuture<FileExtent> consolidationResult = CompletableFuture.supplyAsync(() -> {
                    final List<FetchPlanner.FetchRequestWithFuture> results = consolidationPlanner.get();
                    assertThat(results).hasSize(1);
                    try {
                        return results.get(0).future().get(5, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

                // Consolidation must not have completed yet (still waiting on the in-flight future).
                assertThat(consolidationResult.isDone()).isFalse();

                // Release the regular fetch — both planners should now complete with the same data.
                releaseFetch.countDown();
                assertThat(regularResults.get(0).future().get(5, TimeUnit.SECONDS).data()).isEqualTo(data);
                assertThat(consolidationResult.get(5, TimeUnit.SECONDS).data()).isEqualTo(data);

                // Fetcher called exactly once — consolidation piggybacked on the in-flight fetch.
                verify(fetcher, times(1)).fetch(eq(OBJECT_KEY_A), any(ByteRange.class));
            }
        }

        @Test
        public void cacheHitReturnedWithoutFetch() throws Exception {
            // Consolidation planner must reuse a cached entry without calling the fetcher.
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] cachedData = "hot-data".getBytes();
                final long recentTimestamp = time.milliseconds();
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                final FetchPlanner regularPlanner = createFetchPlannerWithCustomThreshold(
                    keyAlignmentStrategy, caffeineCache, coordinates,
                    60 * 1000L, laggingFetchDataExecutor, null
                );

                // Pre-populate cache by running the regular (hot-path) planner.
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(cachedData));
                final List<FetchPlanner.FetchRequestWithFuture> regularResults = regularPlanner.get();
                regularResults.get(0).future().get(5, TimeUnit.SECONDS);

                // Now run a consolidation planner against the same cache.
                final FetchPlanner consolidationPlanner = createConsolidationFetchPlanner(
                    caffeineCache, coordinates
                );
                final List<FetchPlanner.FetchRequestWithFuture> results = consolidationPlanner.get();
                assertThat(results).hasSize(1);

                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.data()).isEqualTo(cachedData);

                // Fetcher was called exactly once (by the regular planner). The consolidation planner
                // must have served the result from cache without a second fetch call.
                verify(fetcher, times(1)).fetch(eq(OBJECT_KEY_A), any(ByteRange.class));
                // A cache hit is hot reuse, counted as recent data, not a cold fetch. Twice total:
                // once by the regular planner that populated the cache, once by the consolidation hit.
                verify(metrics, times(2)).recordRecentDataRequest();
                verify(metrics, never()).recordLaggingConsumerRequest();
                // The peeked extent is a shared cache entry, so it is not this request's to account for
                assertThat(results.get(0).cacheBypassing()).isFalse();
            }
        }

        @Test
        public void cacheMissGoesToColdPathWithoutWriteBack() throws Exception {
            // On a cache miss, consolidation must fetch cold without writing the result into the cache.
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final byte[] coldData = "consolidation-data".getBytes();
                final long recentTimestamp = time.milliseconds();
                final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                    partition0, FindBatchResponse.success(List.of(
                        new BatchInfo(1L, OBJECT_KEY_A.value(),
                            BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                    ), 0, 1)
                );

                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(coldData));

                final FetchPlanner consolidationPlanner = createConsolidationFetchPlanner(
                    caffeineCache, coordinates
                );
                final List<FetchPlanner.FetchRequestWithFuture> results = consolidationPlanner.get();
                assertThat(results).hasSize(1);
                final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
                assertThat(result.data()).isEqualTo(coldData);

                // After the consolidation fetch, the cache entry must still be absent:
                // no write-back should have occurred.
                final List<ObjectFetchRequest> requests = consolidationPlanner.planJobs(coordinates);
                assertThat(requests).hasSize(1);
                assertThat(caffeineCache.get(requests.get(0).toCacheKey())).isNull();
                // A cache miss is a true cold fetch, counted as a lagging request, not recent data.
                verify(metrics).recordLaggingConsumerRequest();
                verify(metrics, never()).recordRecentDataRequest();
                // Nothing wrote the extent to the cache, so no other request can hold it
                assertThat(results.get(0).cacheBypassing()).isTrue();
            }
        }

        @Test
        public void cacheGetCompletionExceptionRecordedAndFallsThroughToColdPath() throws Exception {
            // A concurrent consumer's in-flight load failed: join() throws CompletionException.
            assertCacheGetFailureFallsThroughToColdPath(
                new CompletionException(new RuntimeException("in-flight load failed")));
        }

        @Test
        public void cacheGetCancellationRecordedAndFallsThroughToColdPath() throws Exception {
            // A concurrent consumer's in-flight load was cancelled: join() throws
            // CancellationException (unwrapped, not a CompletionException) — must still fall through.
            assertCacheGetFailureFallsThroughToColdPath(new CancellationException("in-flight load cancelled"));
        }

        /**
         * When the in-flight future joined by cache.get() did not produce a value (failed or
         * cancelled), consolidation records the failure (so a systemic cache-load problem is
         * visible) and still serves the request from the cold path rather than propagating the error.
         */
        private void assertCacheGetFailureFallsThroughToColdPath(final RuntimeException cacheGetFailure) throws Exception {
            final byte[] coldData = "consolidation-data".getBytes();
            final long recentTimestamp = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coordinates = Map.of(
                partition0, FindBatchResponse.success(List.of(
                    new BatchInfo(1L, OBJECT_KEY_A.value(),
                        BatchMetadata.of(partition0, 0, 10, 0, 0, 10, recentTimestamp, TimestampType.CREATE_TIME))
                ), 0, 1)
            );

            // Cache whose get() surfaces the failure exactly as future.join() would.
            final ObjectCache failingCache = mock(ObjectCache.class);
            when(failingCache.get(any())).thenThrow(cacheGetFailure);

            when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(coldData));

            final FetchPlanner consolidationPlanner = createConsolidationFetchPlanner(failingCache, coordinates);
            final List<FetchPlanner.FetchRequestWithFuture> results = consolidationPlanner.get();
            assertThat(results).hasSize(1);

            // Cold path still serves the data despite the cache-get failure.
            final FileExtent result = results.get(0).future().get(5, TimeUnit.SECONDS);
            assertThat(result.data()).isEqualTo(coldData);

            // The swallowed failure is recorded as a cache-fetch failure.
            verify(metrics).cacheFetchFailed();
        }

        private FetchPlanner createConsolidationFetchPlanner(
            ObjectCache cache,
            Map<TopicIdPartition, FindBatchResponse> coordinates
        ) {
            return new FetchPlanner(
                time,
                FetchPlannerTest.OBJECT_KEY_CREATOR,
                keyAlignmentStrategy,
                cache,
                fetcher,
                fetchDataExecutor,
                fetcher,
                60 * 1000L,
                null, // no rate limiter
                laggingFetchDataExecutor,
                null, // no hedge scheduler
                0,    // TTFB hedging disabled
                0,    // total-time hedging disabled
                new ConcurrentHashMap<>(),
                coordinates,
                true, // isConsolidationFetch
                FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                metrics
            );
        }
    }

    /**
     * Cache-hit accounting on the hot path. A fetch must count cache-hit bytes only when the range was
     * already in the cache - never when this caller ran the load, and never when it coalesced onto a load
     * that another caller had already started.
     */
    @Nested
    class CacheHitAccountingTests {
        private final byte[] data = "recent-data".getBytes();

        private Map<TopicIdPartition, FindBatchResponse> coordinatesForA() {
            return Map.of(partition0, FindBatchResponse.success(List.of(
                new BatchInfo(1L, OBJECT_KEY_A.value(),
                    BatchMetadata.of(partition0, 0, data.length, 0, 0, 10, time.milliseconds(),
                        TimestampType.CREATE_TIME))
            ), 0, 1));
        }

        private FileExtent awaitSingleFetch(final FetchPlanner planner) throws Exception {
            final List<CompletableFuture<FileExtent>> futures = planner.get().stream()
                .map(FetchPlanner.FetchRequestWithFuture::future)
                .toList();
            assertThat(futures).hasSize(1);
            return futures.get(0).get();
        }

        /**
         * The load runs on the fetch executor while the caller decides hit vs miss. A same-thread executor
         * makes the load finish before the caller can look at the future, which is the ordering a loaded
         * broker (or CI machine) reaches by chance: a first load must still be a miss.
         */
        @Test
        public void firstLoadIsNotACacheHitWhenTheLoadFinishesBeforeTheCallerObservesTheFuture() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService sameThread = new SameThreadExecutorService()) {
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                final FetchPlanner planner = createHotPathPlannerWithFetchExecutor(
                    caffeineCache, coordinatesForA(), sameThread);

                assertThat(awaitSingleFetch(planner).data()).isEqualTo(data);

                verify(metrics).recordStorageBytesIn(data.length);
                verify(metrics).recordDisklessBytesOut(data.length);
                verify(metrics, never()).recordCacheHitBytes(any(Long.class));
            }
        }

        /** The metric must still fire for a genuine hit: second fetch of the same range, one load. */
        @Test
        public void anAlreadyCachedRangeIsCountedAsACacheHitOnce() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService sameThread = new SameThreadExecutorService()) {
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                awaitSingleFetch(createHotPathPlannerWithFetchExecutor(caffeineCache, coordinatesForA(), sameThread));
                awaitSingleFetch(createHotPathPlannerWithFetchExecutor(caffeineCache, coordinatesForA(), sameThread));

                verify(metrics, times(1)).recordStorageBytesIn(data.length);
                verify(metrics, times(2)).recordDisklessBytesOut(data.length);
                verify(metrics, times(1)).recordCacheHitBytes(data.length);
            }
        }

        /**
         * Coalescing onto another caller's in-flight load is a miss, not a hit: no bytes were served from
         * the cache. This is the case a "did the loader run?" check alone would misclassify.
         */
        @Test
        public void coalescingOntoAnInFlightLoadIsNotACacheHit() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final CountDownLatch loadStarted = new CountDownLatch(1);
                final CountDownLatch releaseLoad = new CountDownLatch(1);
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenAnswer(invocation -> {
                    loadStarted.countDown();
                    assertThat(releaseLoad.await(10, TimeUnit.SECONDS)).isTrue();
                    return ByteBuffer.wrap(data);
                });

                final FetchPlanner first = createHotPathPlannerWithFetchExecutor(
                    caffeineCache, coordinatesForA(), fetchDataExecutor);
                final List<CompletableFuture<FileExtent>> firstFutures = first.get().stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();
                assertThat(loadStarted.await(10, TimeUnit.SECONDS)).isTrue();

                // Second caller finds the in-flight future rather than a cached value.
                final FetchPlanner second = createHotPathPlannerWithFetchExecutor(
                    caffeineCache, coordinatesForA(), fetchDataExecutor);
                final List<CompletableFuture<FileExtent>> secondFutures = second.get().stream()
                    .map(FetchPlanner.FetchRequestWithFuture::future)
                    .toList();

                releaseLoad.countDown();
                assertThat(firstFutures.get(0).get().data()).isEqualTo(data);
                assertThat(secondFutures.get(0).get().data()).isEqualTo(data);

                verify(metrics, times(1)).recordStorageBytesIn(data.length);
                verify(metrics, timeout(1000).times(2)).recordDisklessBytesOut(data.length);
                verify(metrics, never()).recordCacheHitBytes(any(Long.class));
            }
        }
    }

    /**
     * The in-flight gauge has to follow the buffer, not the job: a download that has started holds a
     * buffer, a job still queued holds nothing, and a hedge holds a second one alongside the primary.
     */
    @Nested
    class InFlightChargeTests {
        private final byte[] data = "cold-data".getBytes();

        private Map<TopicIdPartition, FindBatchResponse> coldCoordinates() {
            final long oldTimestamp = time.milliseconds() - 120_000L;
            return Map.of(partition0, FindBatchResponse.success(List.of(
                new BatchInfo(1L, OBJECT_KEY_A.value(),
                    BatchMetadata.of(partition0, 0, data.length, 0, 0, 10, oldTimestamp, TimestampType.CREATE_TIME))
            ), 0, 1));
        }

        @Test
        public void testTheBufferIsChargedForTheLengthOfTheTransferOnly() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService sameThread = new SameThreadExecutorService()) {
                final Map<TopicIdPartition, FindBatchResponse> coordinates = coldCoordinates();
                final long requestedRange = requestedRangeOf(caffeineCache, coordinates);

                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenAnswer(invocation -> {
                    // Mid-transfer: the buffer exists, so the gauge must already carry it
                    verify(metrics).addInFlightLaggingObjectBytes(requestedRange);
                    verify(metrics, never()).addInFlightLaggingObjectBytes(-requestedRange);
                    return ByteBuffer.wrap(data);
                });

                final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                    keyAlignmentStrategy, caffeineCache, coordinates, 60 * 1000L, sameThread, null);
                planner.get().get(0).future().get(5, TimeUnit.SECONDS);

                // The buffer is gone once the transfer ends; what survives is charged by the caller
                verify(metrics).addInFlightLaggingObjectBytes(-requestedRange);
            }
        }

        @Test
        public void testAQueuedJobIsNotCharged() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180)) {
                final ExecutorService neverRuns = mock(ExecutorService.class);
                final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                    keyAlignmentStrategy, caffeineCache, coldCoordinates(), 60 * 1000L, neverRuns, null);

                planner.get();

                // The job is queued, not running: no buffer exists yet
                verify(metrics).recordLaggingConsumerRequest();
                verify(metrics, never()).addInFlightLaggingObjectBytes(anyLong());
                verifyNoInteractions(fetcher);
            }
        }

        /**
         * A hedge is a second buffer that lives alongside the primary's: the loser is never cancelled,
         * so both are real until each finishes. Both must be charged, and both released.
         */
        @Test
        public void testAHedgeChargesItsOwnBufferAndReleasesIt() throws Exception {
            final CountDownLatch primaryBlocked = new CountDownLatch(1);
            final CountDownLatch releasePrimary = new CountDownLatch(1);
            final CountDownLatch hedgeStarted = new CountDownLatch(1);
            final Map<TopicIdPartition, FindBatchResponse> coordinates = coldCoordinates();

            when(fetcher.fetch(any(), any())).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any()))
                .thenAnswer(invocation -> {
                    primaryBlocked.countDown();
                    assertThat(releasePrimary.await(10, TimeUnit.SECONDS)).isTrue();
                    return ByteBuffer.wrap(data);
                })
                .thenAnswer(invocation -> {
                    hedgeStarted.countDown();
                    return ByteBuffer.wrap(data);
                });

            final ScheduledExecutorService hedgeTimers = Executors.newSingleThreadScheduledExecutor();
            final ExecutorService twoThreads = Executors.newFixedThreadPool(2);
            try {
                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    keyAlignmentStrategy,
                    new NullCache(),
                    fetcher,
                    fetchDataExecutor,
                    fetcher,
                    60 * 1000L,
                    null, // no rate limiter
                    twoThreads,
                    hedgeTimers,
                    0,  // TTFB hedging disabled
                    50, // total-time hedging
                    new ConcurrentHashMap<>(),
                    coordinates,
                    false,
                    FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
                    FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                    metrics
                );
                final long range = planner.planJobs(coordinates).get(0).byteRange().size();

                final List<FetchPlanner.FetchRequestWithFuture> results = planner.get();
                assertThat(primaryBlocked.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(hedgeStarted.await(5, TimeUnit.SECONDS)).isTrue();

                // Two transfers are running, so two buffers are charged
                verify(metrics, timeout(5000).times(2)).addInFlightLaggingObjectBytes(range);
                results.get(0).future().get(5, TimeUnit.SECONDS);

                releasePrimary.countDown();
                // ...and both are released, the loser included, once each transfer ends
                verify(metrics, timeout(5000).times(2)).addInFlightLaggingObjectBytes(-range);
            } finally {
                releasePrimary.countDown();
                twoThreads.shutdownNow();
                hedgeTimers.shutdownNow();
            }
        }

        private long requestedRangeOf(
            final ObjectCache cache,
            final Map<TopicIdPartition, FindBatchResponse> coordinates
        ) {
            return createFetchPlannerWithCustomThreshold(
                keyAlignmentStrategy, cache, coordinates, 60 * 1000L, laggingFetchDataExecutor, null)
                .planJobs(coordinates).get(0).byteRange().size();
        }
    }

    /**
     * Queue wait is the half of a slow fetch that per-object timers cannot show: requests arriving faster
     * than a pool drains them look exactly like slow storage in FetchDataTime alone.
     */
    @Nested
    class QueueTimeTests {
        private final byte[] data = "queued-data".getBytes();

        private Map<TopicIdPartition, FindBatchResponse> coordinates(final long timestamp) {
            return Map.of(partition0, FindBatchResponse.success(List.of(
                new BatchInfo(1L, OBJECT_KEY_A.value(),
                    BatchMetadata.of(partition0, 0, data.length, 0, 0, 10, timestamp, TimestampType.CREATE_TIME))
            ), 0, 1));
        }

        @Test
        public void hotPathRecordsTheWaitBeforeTheCacheLoadRuns() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService delayed =
                     new SameThreadExecutorService(() -> ((MockTime) time).sleep(7))) {
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                final FetchPlanner planner = createHotPathPlannerWithFetchExecutor(
                    caffeineCache, coordinates(time.milliseconds()), delayed);
                planner.get().get(0).future().get(5, TimeUnit.SECONDS);

                verify(metrics).fetchQueueFinished(7L);
            }
        }

        /**
         * Queue wait and rate-limit wait are separate meters, and the split only holds while the queue
         * clock is read before the limiter runs. Pin the order, not just the value.
         */
        @Test
        public void coldPathRecordsTheWaitSeparatelyFromRateLimiting() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService delayed =
                     new SameThreadExecutorService(() -> ((MockTime) time).sleep(11))) {
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                final Bucket rateLimiter = Bucket.builder()
                    .addLimit(limit -> limit.capacity(10).refillGreedy(10, Duration.ofSeconds(1)))
                    .build();

                final FetchPlanner planner = createFetchPlannerWithCustomThreshold(
                    keyAlignmentStrategy, caffeineCache, coordinates(time.milliseconds() - 120_000L),
                    60 * 1000L, delayed, rateLimiter
                );
                planner.get().get(0).future().get(5, TimeUnit.SECONDS);

                verify(metrics).recordLaggingConsumerRequest();
                // Only the queue wait, and read before the limiter: moving the call after
                // applyRateLimit() would fold the limiter's wait into this sample
                verify(metrics).fetchQueueFinished(11L);
                final InOrder inOrder = inOrder(metrics);
                inOrder.verify(metrics).fetchQueueFinished(11L);
                inOrder.verify(metrics).recordRateLimitWaitTime(anyLong());
            }
        }

        /**
         * The cache does synchronous lookup and bookkeeping before it hands the load to the executor,
         * and that is not queue wait. Capturing the clock before computeIfAbsent would report cache
         * contention as pool saturation.
         */
        @Test
        public void hotPathExcludesTheCacheLookupFromTheWait() throws Exception {
            final ObjectCache lookupTakesTime = mock(ObjectCache.class);
            when(lookupTakesTime.computeIfAbsent(any(), any(), any(), any())).thenAnswer(invocation -> {
                final CacheKey key = invocation.getArgument(0);
                final Function<CacheKey, FileExtent> load = invocation.getArgument(1);
                final Runnable onLoadStarted = invocation.getArgument(3);
                ((MockTime) time).sleep(5);   // cache lookup and bookkeeping
                onLoadStarted.run();          // the load is handed to the executor here
                ((MockTime) time).sleep(3);   // queued
                return CompletableFuture.completedFuture(load.apply(key));
            });
            when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
            when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

            final FetchPlanner planner = createHotPathPlannerWithFetchExecutor(
                lookupTakesTime, coordinates(time.milliseconds()), fetchDataExecutor);
            planner.get().get(0).future().get(5, TimeUnit.SECONDS);

            verify(metrics).fetchQueueFinished(3L);
        }

        @Test
        public void aCacheHitQueuesForNothing() throws Exception {
            try (CaffeineCache caffeineCache = new CaffeineCache(100, 0, 3600, 180);
                 SameThreadExecutorService sameThread = new SameThreadExecutorService()) {
                when(fetcher.fetch(eq(OBJECT_KEY_A), any(ByteRange.class))).thenReturn(mock(ReadableByteChannel.class));
                when(fetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(data));

                final Map<TopicIdPartition, FindBatchResponse> recent = coordinates(time.milliseconds());
                createHotPathPlannerWithFetchExecutor(caffeineCache, recent, sameThread)
                    .get().get(0).future().get(5, TimeUnit.SECONDS);
                // The second fetch is served from the cache, so no job is submitted for it
                createHotPathPlannerWithFetchExecutor(caffeineCache, recent, sameThread)
                    .get().get(0).future().get(5, TimeUnit.SECONDS);

                verify(metrics, times(1)).fetchQueueFinished(anyLong());
            }
        }
    }

    /**
     * Hot path only (lagging feature disabled, so every request takes it), with the fetch executor under
     * the test's control: it decides whether a load completes before or after the caller observes the
     * future, which is what cache-hit accounting turns on.
     */
    private FetchPlanner createHotPathPlannerWithFetchExecutor(
        final ObjectCache cache,
        final Map<TopicIdPartition, FindBatchResponse> batchCoordinates,
        final ExecutorService hotPathFetchExecutor
    ) {
        return new FetchPlanner(
            time,
            FetchPlannerTest.OBJECT_KEY_CREATOR,
            keyAlignmentStrategy,
            cache,
            fetcher,
            hotPathFetchExecutor,
            fetcher,
            60 * 1000L,
            null, // no rate limiter
            null, // lagging feature disabled: always hot path
            null, // no hedge scheduler
            0, // TTFB hedging disabled
            0, // total-time hedging disabled
            new ConcurrentHashMap<>(),
            batchCoordinates,
            false,
            FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES,
            FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
            metrics
        );
    }

    /** Runs submitted tasks on the calling thread, so a cache load completes within computeIfAbsent. */
    private static final class SameThreadExecutorService extends AbstractExecutorService implements AutoCloseable {
        private volatile boolean shutdown;
        private final Runnable beforeRun;

        private SameThreadExecutorService() {
            this(() -> { });
        }

        // Stands in for queueing: the hook runs on submission, before the task itself
        private SameThreadExecutorService(final Runnable beforeRun) {
            this.beforeRun = beforeRun;
        }

        @Override
        public void execute(final Runnable command) {
            if (shutdown) {
                throw new RejectedExecutionException("executor is shut down");
            }
            beforeRun.run();
            command.run();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(final long timeout, final TimeUnit unit) {
            return true;
        }

        @Override
        public void close() {
            shutdown();
        }
    }

    @Nested
    class ColdObjectByteBudgetTests {
        private final Uuid topicId = Uuid.randomUuid();
        private final TopicIdPartition p0 = new TopicIdPartition(topicId, 0, "diskless-topic");
        private final TopicIdPartition p1 = new TopicIdPartition(topicId, 1, "diskless-topic");
        private final TopicIdPartition p2 = new TopicIdPartition(topicId, 2, "diskless-topic");
        private final KeyAlignmentStrategy fixed4MiB = new FixedBlockAlignment(4 * 1024 * 1024);

        private FetchPlanner createBudgetedPlanner(
            final Map<TopicIdPartition, FindBatchResponse> coords,
            final boolean isConsolidationFetch,
            final long maxColdObjectBytes,
            final ExecutorService dataExec
        ) {
            return createBudgetedPlanner(
                coords,
                isConsolidationFetch,
                maxColdObjectBytes,
                FetchPlanner.UNBOUNDED_LAGGING_OBJECTS,
                dataExec
            );
        }

        private FetchPlanner createBudgetedPlanner(
            final Map<TopicIdPartition, FindBatchResponse> coords,
            final boolean isConsolidationFetch,
            final long maxColdObjectBytes,
            final int maxLaggingObjects,
            final ExecutorService dataExec
        ) {
            final ObjectFetcher hotFetcher = mock(ObjectFetcher.class);
            final ObjectFetcher laggingFetcher = mock(ObjectFetcher.class);
            return new FetchPlanner(
                time,
                OBJECT_KEY_CREATOR,
                fixed4MiB,
                new NullCache(),
                hotFetcher,
                dataExec,
                laggingFetcher,
                60_000L,
                null,
                dataExec,
                null,
                0L,
                0L,
                new ConcurrentHashMap<>(),
                coords,
                isConsolidationFetch,
                maxColdObjectBytes,
                maxLaggingObjects,
                metrics
            );
        }

        private BatchInfo batch(
            final TopicIdPartition tp,
            final long id,
            final String objKey,
            final long byteOffset,
            final int byteSize,
            final long baseOffset,
            final long timestamp
        ) {
            return new BatchInfo(
                id,
                objKey,
                BatchMetadata.of(tp, byteOffset, byteSize, baseOffset, baseOffset, timestamp, timestamp, TimestampType.CREATE_TIME)
            );
        }

        @Test
        void boundsPhysicalColdObjectBytesAcrossPartitionsAndTrimsLaterPartitionsCleanly() {
            final long oldTs = time.milliseconds() - 120_000L;
            // Round-robin admits batch 0 of p0 (100 B) and p1 (100 B) before trying p2's batch 0
            // (200 KiB), then stops before batch 1 of p0/p1 expands by another 200 KiB past 250 KiB.
            // Planning trims p3 (whose 200 KiB batch 0 exceeds the remaining budget) to an empty
            // `Errors.NONE` response preserving LSO and high watermark.
            final TopicIdPartition p3 = new TopicIdPartition(topicId, 3, "diskless-topic");
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-0", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "obj-0", 200_000L, 100, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "obj-1", 0L, 100, 0L, oldTs),
                batch(p1, 4L, "obj-1", 200_000L, 100, 1L, oldTs)
            ), 0L, 20L));
            coords.put(p2, FindBatchResponse.success(List.of(
                batch(p2, 5L, "obj-2", 0L, 200_000, 0L, oldTs)
            ), 0L, 25L));
            coords.put(p3, FindBatchResponse.success(List.of(
                batch(p3, 6L, "obj-3", 0L, 200_000, 0L, oldTs)
            ), 5L, 30L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(coords, true, 250_000L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            final long totalPlannedBytes = planned.requestsWithFutures().stream()
                .mapToLong(r -> r.request().byteRange().size())
                .sum();

            assertThat(totalPlannedBytes).isLessThanOrEqualTo(250_000L);
            assertThat(planned.batchCoordinates().get(p0).batches())
                .extracting(BatchInfo::batchId)
                .containsExactly(1L);
            assertThat(planned.batchCoordinates().get(p1).batches())
                .extracting(BatchInfo::batchId)
                .containsExactly(3L);
            assertThat(planned.batchCoordinates().get(p2).batches())
                .extracting(BatchInfo::batchId)
                .containsExactly(5L);
            assertThat(planned.batchCoordinates().get(p3).batches()).isEmpty();
            assertThat(planned.batchCoordinates().get(p3).logStartOffset()).isEqualTo(5L);
            assertThat(planned.batchCoordinates().get(p3).highWatermark()).isEqualTo(30L);
        }

        @Test
        void minOneMessageGrantAdmitsFirstBatchEvenWhenSingleExtentExceedsBudget() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-big", 0L, 500_000, 0L, oldTs),
                batch(p0, 2L, "obj-next", 0L, 100, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "obj-p1", 0L, 100, 0L, oldTs)
            ), 0L, 20L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(coords, true, 100_000L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p0).batches().get(0).batchId()).isEqualTo(1L);
            assertThat(planned.batchCoordinates().get(p1).batches()).isEmpty();
            assertThat(planned.requestsWithFutures()).hasSize(1);
        }

        @Test
        void colocatedBatchesInsideExistingBoundingRangeChargeZeroMarginalBytes() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-shared", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "obj-shared", 10_000L, 100, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "obj-shared", 5_000L, 100, 0L, oldTs)
            ), 0L, 20L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(coords, true, 10_100L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(2);
            assertThat(planned.batchCoordinates().get(p1).batches()).hasSize(1);
            assertThat(planned.requestsWithFutures()).hasSize(1);
            assertThat(planned.requestsWithFutures().get(0).request().byteRange().size()).isEqualTo(10_100L);
        }

        @Test
        void consolidationRecentAlignedBlocksRespectColdByteBudget() {
            final long recentTs = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-r0", 0L, 100, 0L, recentTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 2L, "obj-r1", 0L, 100, 0L, recentTs)
            ), 0L, 20L));

            final ExecutorService exec = new SameThreadExecutorService();
            // FixedBlockAlignment is 4 MiB. A 5 MiB budget fits one 4 MiB aligned block, not two.
            final FetchPlanner planner = createBudgetedPlanner(coords, true, 5 * 1024 * 1024L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p1).batches()).isEmpty();
            assertThat(planned.requestsWithFutures()).hasSize(1);
        }

        @Test
        void nonConsolidationHotPathDoesNotCountAgainstColdByteBudget() {
            final long recentTs = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-h0", 0L, 100, 0L, recentTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 2L, "obj-h1", 0L, 100, 0L, recentTs)
            ), 0L, 20L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(coords, false, 100L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p1).batches()).hasSize(1);
            assertThat(planned.requestsWithFutures()).hasSize(2);
        }

        @Test
        void laggingPartitionExhaustingColdBudgetDoesNotDropHotConsumerPartitions() {
            final long oldTs = time.milliseconds() - 120_000L;
            final long recentTs = time.milliseconds();
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-cold-0", 0L, 200_000, 0L, oldTs),
                batch(p0, 2L, "obj-cold-1", 0L, 200_000, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "obj-hot-0", 0L, 100, 0L, recentTs)
            ), 0L, 20L));
            coords.put(p2, FindBatchResponse.success(List.of(
                batch(p2, 4L, "obj-cold-2", 0L, 200_000, 0L, oldTs)
            ), 0L, 30L));

            final ExecutorService exec = new SameThreadExecutorService();
            // Cold budget fits only obj-cold-0 (200 KiB), trims obj-cold-1 and p2 (obj-cold-2),
            // and still admits hot partition p1 because hot reads charge 0 cold bytes.
            final FetchPlanner planner = createBudgetedPlanner(coords, false, 250_000L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p1).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p2).batches()).isEmpty();
            assertThat(planned.requestsWithFutures()).hasSize(2);
        }

        @Test
        void consumerFetchClassifiesObjectRecencyAcrossAllCoordinatesBeforeTrimming() {
            final long oldTs = time.milliseconds() - 120_000L;
            final long recentTs = time.milliseconds();
            // A shared WAL object holds old batches at offsets 0 and 1_000_000 plus a recent batch
            // at 1_000_100. Precomputing maxTimestamp classifies the whole object as recent (hot)
            // before trimming, so a 10 KiB cold budget doesn't stop at batch 2 or bypass the cache.
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-mixed", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "obj-mixed", 1_000_000L, 100, 1L, oldTs),
                batch(p0, 3L, "obj-mixed", 1_000_100L, 100, 2L, recentTs)
            ), 0L, 10L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(coords, false, 10_000L, exec);

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(3);
            assertThat(planned.requestsWithFutures()).hasSize(1);
            assertThat(planned.requestsWithFutures().get(0).request().lagging()).isFalse();
            assertThat(planned.requestsWithFutures().get(0).cacheBypassing()).isFalse();
        }

        @Test
        void zeroOrNegativeBudgetEnforcesMinOneMessageGrantWithoutDisablingCap() {
            final long oldTs = time.milliseconds() - 120_000L;
            final long recentTs = time.milliseconds() - 5_000L;

            for (final long budget : new long[] {0L, -1L}) {
                final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
                coords.put(p0, FindBatchResponse.success(List.of(
                    batch(p0, 1L, "obj-cold-0", 0L, 100, 0L, oldTs),
                    batch(p0, 2L, "obj-cold-1", 0L, 100, 1L, oldTs)
                ), 0L, 10L));
                coords.put(p1, FindBatchResponse.success(List.of(
                    batch(p1, 3L, "obj-hot-0", 0L, 100, 0L, recentTs)
                ), 0L, 20L));
                coords.put(p2, FindBatchResponse.success(List.of(
                    batch(p2, 4L, "obj-cold-2", 0L, 100, 0L, oldTs)
                ), 5L, 30L));

                final ExecutorService exec = new SameThreadExecutorService();
                final FetchPlanner planner = createBudgetedPlanner(coords, false, budget, exec);

                final FetchPlanner.PlannedFetch planned = planner.plan();
                assertThat(planned.batchCoordinates().get(p0).batches())
                    .extracting(BatchInfo::objectKey)
                    .containsExactly("obj-cold-0");
                assertThat(planned.batchCoordinates().get(p1).batches())
                    .extracting(BatchInfo::objectKey)
                    .containsExactly("obj-hot-0");
                assertThat(planned.batchCoordinates().get(p2).batches()).isEmpty();
                assertThat(planned.batchCoordinates().get(p2).errors())
                    .isEqualTo(org.apache.kafka.common.protocol.Errors.NONE);
                assertThat(planned.batchCoordinates().get(p2).logStartOffset()).isEqualTo(5L);
                assertThat(planned.batchCoordinates().get(p2).highWatermark()).isEqualTo(30L);
                assertThat(planned.requestsWithFutures())
                    .extracting(r -> r.request().objectKey())
                    .containsExactlyInAnyOrder(
                        OBJECT_KEY_CREATOR.from("obj-cold-0"),
                        OBJECT_KEY_CREATOR.from("obj-hot-0")
                    );
            }
        }

        @Test
        void roundRobinAdmitsAndSubmitsBatchZeroAcrossAllPartitionsBeforeBatchOne() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "p0-b0", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "p0-b1", 0L, 100, 1L, oldTs),
                batch(p0, 3L, "p0-b2", 0L, 100, 2L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 4L, "p1-b0", 0L, 100, 0L, oldTs),
                batch(p1, 5L, "p1-b1", 0L, 100, 1L, oldTs),
                batch(p1, 6L, "p1-b2", 0L, 100, 2L, oldTs)
            ), 0L, 10L));
            coords.put(p2, FindBatchResponse.success(List.of(
                batch(p2, 7L, "p2-b0", 0L, 100, 0L, oldTs),
                batch(p2, 8L, "p2-b1", 0L, 100, 1L, oldTs),
                batch(p2, 9L, "p2-b2", 0L, 100, 2L, oldTs)
            ), 0L, 10L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, FetchPlanner.UNBOUNDED_LAGGING_OBJECTS, exec
            );

            final List<FetchPlanner.ObjectFetchRequest> planned = planner.planJobs(coords);
            assertThat(planned)
                .extracting(r -> r.objectKey().value())
                .containsExactly(
                    "p0-b0", "p1-b0", "p2-b0",
                    "p0-b1", "p1-b1", "p2-b1",
                    "p0-b2", "p1-b2", "p2-b2"
                );
        }

        @Test
        void boundsLaggingObjectsAcrossMultiPartitionBurstWithRoundRobinFairness() {
            final long oldTs = time.milliseconds() - 120_000L;
            final int numPartitions = 67;
            final int batchesPerPartition = 10;
            final int maxLaggingObjects = 256;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            final List<TopicIdPartition> partitions = new ArrayList<>(numPartitions);
            long batchId = 1L;
            for (int p = 0; p < numPartitions; p++) {
                final TopicIdPartition tp = new TopicIdPartition(topicId, p, "connect-topic");
                partitions.add(tp);
                final List<BatchInfo> batches = new ArrayList<>(batchesPerPartition);
                for (int b = 0; b < batchesPerPartition; b++) {
                    batches.add(batch(tp, batchId++, "p" + p + "-b" + b, 0L, 2_048, b, oldTs));
                }
                coords.put(tp, FindBatchResponse.success(batches, 0L, 100L));
            }

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, 50L * 1024 * 1024, maxLaggingObjects, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.requestsWithFutures()).hasSize(maxLaggingObjects);
            // Every partition's batch 0 enters the queue in the first 67 slots.
            for (int p = 0; p < numPartitions; p++) {
                assertThat(planned.requestsWithFutures().get(p).request().objectKey().value())
                    .isEqualTo("p" + p + "-b0");
            }
            // 256 / 67 = 3 full rounds (201) + 55 partitions in round 3.
            for (int p = 0; p < numPartitions; p++) {
                final int expectedBatches = p < (maxLaggingObjects % numPartitions) ? 4 : 3;
                final List<BatchInfo> admitted = planned.batchCoordinates().get(partitions.get(p)).batches();
                assertThat(admitted).hasSize(expectedBatches);
                for (int b = 0; b < expectedBatches; b++) {
                    assertThat(admitted.get(b).metadata().baseOffset()).isEqualTo(b);
                }
            }
        }

        @Test
        void laggingObjectCapSmallerThanPartitionsTrimsDeferredPartitionsPreservingOffsets() {
            final long oldTs = time.milliseconds() - 120_000L;
            final TopicIdPartition p3 = new TopicIdPartition(topicId, 3, "diskless-topic");
            final TopicIdPartition p4 = new TopicIdPartition(topicId, 4, "diskless-topic");
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(batch(p0, 1L, "o0", 0L, 100, 0L, oldTs)), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(batch(p1, 2L, "o1", 0L, 100, 0L, oldTs)), 0L, 20L));
            coords.put(p2, FindBatchResponse.success(List.of(batch(p2, 3L, "o2", 0L, 100, 0L, oldTs)), 0L, 30L));
            coords.put(p3, FindBatchResponse.success(List.of(batch(p3, 4L, "o3", 0L, 100, 0L, oldTs)), 7L, 40L));
            coords.put(p4, FindBatchResponse.success(List.of(batch(p4, 5L, "o4", 0L, 100, 0L, oldTs)), 9L, 50L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, 3, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.requestsWithFutures()).hasSize(3);
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p1).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p2).batches()).hasSize(1);
            assertThat(planned.batchCoordinates().get(p3).batches()).isEmpty();
            assertThat(planned.batchCoordinates().get(p3).errors()).isEqualTo(org.apache.kafka.common.protocol.Errors.NONE);
            assertThat(planned.batchCoordinates().get(p3).logStartOffset()).isEqualTo(7L);
            assertThat(planned.batchCoordinates().get(p3).highWatermark()).isEqualTo(40L);
            assertThat(planned.batchCoordinates().get(p4).batches()).isEmpty();
            assertThat(planned.batchCoordinates().get(p4).logStartOffset()).isEqualTo(9L);
            assertThat(planned.batchCoordinates().get(p4).highWatermark()).isEqualTo(50L);
        }

        @Test
        void stoppedPartitionNeverAdmitsLaterBatchAfterCapRejectionPreventingOffsetGaps() {
            final long oldTs = time.milliseconds() - 120_000L;
            // Batch 2 shares already-admitted `obj-0` (0 extra objects, 0 extra bytes), but the
            // 1-object cap rejects batch 1 (`obj-1`). Round-robin must stop p0 permanently so it
            // doesn't admit [b0, b2] with an offset gap at b1.
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-0", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "obj-1", 0L, 100, 1L, oldTs),
                batch(p0, 3L, "obj-0", 50L, 50, 2L, oldTs)
            ), 0L, 10L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, 1, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches())
                .extracting(BatchInfo::batchId)
                .containsExactly(1L);
            assertThat(planned.requestsWithFutures()).hasSize(1);
        }

        @Test
        void colocatedBatchesInAlreadyAdmittedLaggingObjectCostZeroExtraObjectSlots() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "obj-shared", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "obj-shared", 200L, 100, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "obj-shared", 400L, 100, 0L, oldTs)
            ), 0L, 20L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, 1, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches()).hasSize(2);
            assertThat(planned.batchCoordinates().get(p1).batches()).hasSize(1);
            assertThat(planned.requestsWithFutures()).hasSize(1);
        }

        @Test
        void zeroOrNegativeLaggingObjectCapEnforcesMinOneMessageGrantWithoutDisablingCap() {
            final long oldTs = time.milliseconds() - 120_000L;
            for (final int objectCap : new int[] {0, -5}) {
                final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
                coords.put(p0, FindBatchResponse.success(List.of(
                    batch(p0, 1L, "obj-0", 0L, 100, 0L, oldTs),
                    batch(p0, 2L, "obj-1", 0L, 100, 1L, oldTs)
                ), 0L, 10L));
                coords.put(p1, FindBatchResponse.success(List.of(
                    batch(p1, 3L, "obj-2", 0L, 100, 0L, oldTs)
                ), 3L, 20L));

                final ExecutorService exec = new SameThreadExecutorService();
                final FetchPlanner planner = createBudgetedPlanner(
                    coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, objectCap, exec
                );

                final FetchPlanner.PlannedFetch planned = planner.plan();
                assertThat(planned.batchCoordinates().get(p0).batches())
                    .extracting(BatchInfo::objectKey)
                    .containsExactly("obj-0");
                assertThat(planned.batchCoordinates().get(p1).batches()).isEmpty();
                assertThat(planned.batchCoordinates().get(p1).logStartOffset()).isEqualTo(3L);
                assertThat(planned.batchCoordinates().get(p1).highWatermark()).isEqualTo(20L);
                assertThat(planned.requestsWithFutures()).hasSize(1);
            }
        }

        @Test
        void hotPartitionsRemainExemptAfterLaggingPartitionsExhaustObjectCap() {
            final long oldTs = time.milliseconds() - 120_000L;
            final long recentTs = time.milliseconds() - 5_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(
                batch(p0, 1L, "cold-0", 0L, 100, 0L, oldTs),
                batch(p0, 2L, "cold-1", 0L, 100, 1L, oldTs)
            ), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(
                batch(p1, 3L, "cold-2", 0L, 100, 0L, oldTs)
            ), 0L, 20L));
            coords.put(p2, FindBatchResponse.success(List.of(
                batch(p2, 4L, "hot-0", 0L, 100, 0L, recentTs),
                batch(p2, 5L, "hot-1", 0L, 100, 1L, recentTs),
                batch(p2, 6L, "hot-2", 0L, 100, 2L, recentTs)
            ), 0L, 30L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, false, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, 1, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.batchCoordinates().get(p0).batches())
                .extracting(BatchInfo::objectKey)
                .containsExactly("cold-0");
            assertThat(planned.batchCoordinates().get(p1).batches()).isEmpty();
            assertThat(planned.batchCoordinates().get(p2).batches())
                .extracting(BatchInfo::objectKey)
                .containsExactly("hot-0", "hot-1", "hot-2");
            assertThat(planned.requestsWithFutures()).hasSize(4);
        }

        @Test
        void dualBudgetStopsAtWhicheverCapHitsFirst() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(batch(p0, 1L, "o0", 0L, 10_000, 0L, oldTs)), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(batch(p1, 2L, "o1", 0L, 10_000, 0L, oldTs)), 0L, 10L));
            coords.put(p2, FindBatchResponse.success(List.of(batch(p2, 3L, "o2", 0L, 10_000, 0L, oldTs)), 0L, 10L));

            final ExecutorService exec = new SameThreadExecutorService();
            // Byte cap tighter (15 KiB -> 1 object) while object cap allows 3.
            final FetchPlanner byteTight = createBudgetedPlanner(coords, false, 15_000L, 3, exec);
            assertThat(byteTight.plan().requestsWithFutures()).hasSize(1);

            // Object cap tighter (2 objects) while byte cap allows 100 KiB.
            final FetchPlanner objTight = createBudgetedPlanner(coords, false, 100_000L, 2, exec);
            assertThat(objTight.plan().requestsWithFutures()).hasSize(2);
        }

        @Test
        void consolidationFetchIgnoresLaggingObjectCap() {
            final long oldTs = time.milliseconds() - 120_000L;
            final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
            coords.put(p0, FindBatchResponse.success(List.of(batch(p0, 1L, "o0", 0L, 100, 0L, oldTs)), 0L, 10L));
            coords.put(p1, FindBatchResponse.success(List.of(batch(p1, 2L, "o1", 0L, 100, 0L, oldTs)), 0L, 10L));
            coords.put(p2, FindBatchResponse.success(List.of(batch(p2, 3L, "o2", 0L, 100, 0L, oldTs)), 0L, 10L));

            final ExecutorService exec = new SameThreadExecutorService();
            final FetchPlanner planner = createBudgetedPlanner(
                coords, true, FetchPlanner.UNBOUNDED_COLD_OBJECT_BYTES, 1, exec
            );

            final FetchPlanner.PlannedFetch planned = planner.plan();
            assertThat(planned.requestsWithFutures()).hasSize(3);
        }
    }
}
