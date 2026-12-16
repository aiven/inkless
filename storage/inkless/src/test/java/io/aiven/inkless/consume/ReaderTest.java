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
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.storage.log.FetchIsolation;
import org.apache.kafka.server.storage.log.FetchParams;
import org.apache.kafka.server.storage.log.FetchPartitionData;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import io.aiven.inkless.cache.FixedBlockAlignment;
import io.aiven.inkless.cache.KeyAlignmentStrategy;
import io.aiven.inkless.cache.NullCache;
import io.aiven.inkless.cache.ObjectCache;
import io.aiven.inkless.common.ByteRange;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.common.PlainObjectKey;
import io.aiven.inkless.control_plane.BatchInfo;
import io.aiven.inkless.control_plane.BatchMetadata;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.FindBatchRequest;
import io.aiven.inkless.control_plane.FindBatchResponse;
import io.aiven.inkless.generated.FileExtent;
import io.aiven.inkless.storage_backend.common.KeyNotFoundException;
import io.aiven.inkless.storage_backend.common.ObjectFetcher;
import io.aiven.inkless.storage_backend.common.SizedReadableByteChannel;
import io.aiven.inkless.storage_backend.common.StorageBackend;
import io.aiven.inkless.storage_backend.common.StorageBackendException;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class ReaderTest {
    private static final ObjectKeyCreator OBJECT_KEY_CREATOR = ObjectKey.creator("", false);
    private static final KeyAlignmentStrategy KEY_ALIGNMENT_STRATEGY = new FixedBlockAlignment(Integer.MAX_VALUE);
    private static final ObjectCache OBJECT_CACHE = new NullCache();

    // Spy executors for top-level tests (testReaderEmptyRequests, testClose)
    // Note: Nested test classes (RateLimitingTests, ErrorMetricTests) create their own executors
    // in @BeforeEach for proper lifecycle management and avoid interfering with spy verification
    @Spy
    private final ExecutorService metadataExecutor = Executors.newSingleThreadExecutor();
    @Spy
    private final ExecutorService fetchDataExecutor = Executors.newSingleThreadExecutor();
    // Spy executor for lagging fetch operations used by top-level tests; nested tests manage their own lagging executors
    @Spy
    private final ExecutorService laggingFetchDataExecutor = Executors.newSingleThreadExecutor();

    @Mock
    private ControlPlane controlPlane;
    @Mock
    private ObjectFetcher objectFetcher;
    private final FetchParams fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID,
        -1L,
        0L,
        1,
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK,
        Optional.empty()
    );
    @Mock
    private InklessFetchMetrics fetchMetrics;

    private final Time time = new MockTime();
    private final BrokerTopicStats brokerTopicStats = new BrokerTopicStats();

    @Test
    public void testReaderEmptyRequests() throws IOException {
        try (final var reader = getReader()) {
            final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, Collections.emptyMap());
            verify(metadataExecutor, atLeastOnce()).execute(any());
            verifyNoInteractions(fetchDataExecutor);
            assertThat(fetch.join()).isEqualTo(Collections.emptyMap());
        }
    }

    @Test
    public void testClose() throws Exception {
        final var reader = getReader();
        reader.close();
        verify(metadataExecutor, atLeastOnce()).shutdown();
        verify(fetchDataExecutor, atLeastOnce()).shutdown();
        verify(laggingFetchDataExecutor, atLeastOnce()).shutdown();
    }

    @Nested
    class AllOfFileExtentsTests {
        private CompletableFuture<List<FileExtentResult>> allOfFileExtents(
            final List<FetchPlanner.FetchRequestWithFuture> requestsWithFutures
        ) {
            return Reader.allOfFileExtents(
                requestsWithFutures, time, fetchMetrics, new Reader.InFlightObjectBytes(fetchMetrics),
                new Reader.FailedReadLog(time, mock(Logger.class)));
        }

        /**
         * Tests that allOfFileExtents preserves the original input order regardless of completion order.
         */
        @Test
        public void testAllOfFileExtentsPreservesOrder() {
            // Create file extents with distinct identifiers
            final ObjectKey objectKeyA = PlainObjectKey.create("prefix", "object-a");
            final ObjectKey objectKeyB = PlainObjectKey.create("prefix", "object-b");
            final ObjectKey objectKeyC = PlainObjectKey.create("prefix", "object-c");
            final ByteRange range = new ByteRange(0, 10);

            final FileExtent extentA = FileFetchJob.createFileExtent(objectKeyA, range, ByteBuffer.allocate(10));
            final FileExtent extentB = FileFetchJob.createFileExtent(objectKeyB, range, ByteBuffer.allocate(10));
            final FileExtent extentC = FileFetchJob.createFileExtent(objectKeyC, range, ByteBuffer.allocate(10));

            // Create uncompleted futures
            final CompletableFuture<FileExtent> futureA = new CompletableFuture<>();
            final CompletableFuture<FileExtent> futureB = new CompletableFuture<>();
            final CompletableFuture<FileExtent> futureC = new CompletableFuture<>();

            // Complete in reverse order: C, B, A
            futureC.complete(extentC);
            futureB.complete(extentB);
            futureA.complete(extentA);

            // Create requests with futures: A, B, C
            final List<FetchPlanner.FetchRequestWithFuture> orderedRequests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(objectKeyA, range, 0L, false),
                    futureA,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(objectKeyB, range, 0L, false),
                    futureB,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(objectKeyC, range, 0L, false),
                    futureC,
                    false
                )
            );

            // Call allOfFileExtents
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(orderedRequests);

            // Verify result order is preserved as A, B, C (not C, B, A which was the completion order)
            final List<FileExtentResult> result = resultFuture.join();
            assertThat(result)
                .hasSize(3)
                .allSatisfy(r -> assertThat(r).isInstanceOf(FileExtentResult.Success.class))
                .extracting(r -> ((FileExtentResult.Success) r).extent().object())
                .containsExactly(objectKeyA.value(), objectKeyB.value(), objectKeyC.value());
        }

        /**
         * Tests that allOfFileExtents returns immediately without blocking the calling thread.
         */
        @Test
        public void testAllOfFileExtentsDoesNotBlock() {
            // Create an incomplete future
            final ObjectKey testObjectKey = PlainObjectKey.create("prefix", "object");
            final ByteRange range = new ByteRange(0, 10);
            final CompletableFuture<FileExtent> incompleteFuture = new CompletableFuture<>();

            final List<FetchPlanner.FetchRequestWithFuture> requests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(testObjectKey, range, 0L, false),
                    incompleteFuture,
                    false
                )
            );

            // Call allOfFileExtents - this should return immediately without blocking
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(requests);

            // Verify the result is not yet complete (proves non-blocking behavior)
            assertThat(resultFuture).isNotCompleted();

            // Complete the input future
            final ObjectKey objectKey = PlainObjectKey.create("prefix", "object");
            final FileExtent extent = FileFetchJob.createFileExtent(objectKey, new ByteRange(0, 10), ByteBuffer.allocate(10));
            incompleteFuture.complete(extent);

            // Verify the result completes and contains the expected value
            assertThat(resultFuture.join())
                .hasSize(1)
                .allSatisfy(r -> assertThat(r).isInstanceOf(FileExtentResult.Success.class))
                .extracting(r -> ((FileExtentResult.Success) r).extent().object())
                .containsExactly(objectKey.value());
        }

        /**
         * Tests partial failure handling: when some futures fail, allOfFileExtents returns Failure results
         * for failed fetches while preserving successful results.
         * <p>
         * This simulates the critical scenario where lagging consumer requests are rejected (e.g., due to
         * rate limiting or executor rejection) while hot path requests succeed.
         */
        @Test
        public void testPartialFailureHandling() {
            // Create successful extents for hot path
            final ObjectKey hotKey1 = PlainObjectKey.create("prefix", "hot-object-1");
            final ObjectKey hotKey2 = PlainObjectKey.create("prefix", "hot-object-2");
            final ByteRange range = new ByteRange(0, 10);
            final FileExtent hotExtent1 = FileFetchJob.createFileExtent(hotKey1, range, ByteBuffer.allocate(10));
            final FileExtent hotExtent2 = FileFetchJob.createFileExtent(hotKey2, range, ByteBuffer.allocate(10));

            // Create futures: success, failure, success pattern
            final CompletableFuture<FileExtent> successFuture1 = CompletableFuture.completedFuture(hotExtent1);
            final CompletableFuture<FileExtent> failedFuture = CompletableFuture.failedFuture(
                new RuntimeException("Lagging consumer request rejected")
            );
            final CompletableFuture<FileExtent> successFuture2 = CompletableFuture.completedFuture(hotExtent2);

            final List<FetchPlanner.FetchRequestWithFuture> mixedRequests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(hotKey1, range, 0L, false),
                    successFuture1,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(hotKey2, range, 0L, false),
                    failedFuture,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(hotKey2, range, 0L, false),
                    successFuture2,
                    false
                )
            );

            // Call allOfFileExtents
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(mixedRequests);

            // Verify the result completes successfully (no exception propagation)
            assertThat(resultFuture).succeedsWithin(java.time.Duration.ofSeconds(1));

            final List<FileExtentResult> result = resultFuture.join();

            // Verify we have 3 results (not failing the entire request)
            assertThat(result).hasSize(3);

            // Verify first result is successful
            assertThat(result.get(0)).isInstanceOf(FileExtentResult.Success.class);
            final FileExtent extent1 = ((FileExtentResult.Success) result.get(0)).extent();
            assertThat(extent1.object()).isEqualTo(hotKey1.value());
            assertThat(extent1.data()).isNotEmpty();

            // Verify second result is failure
            assertThat(result.get(1)).isInstanceOf(FileExtentResult.Failure.class);
            final Throwable error = ((FileExtentResult.Failure) result.get(1)).error();
            assertThat(error).hasMessageContaining("Lagging consumer request rejected");

            // Verify third result is successful
            assertThat(result.get(2)).isInstanceOf(FileExtentResult.Success.class);
            final FileExtent extent3 = ((FileExtentResult.Success) result.get(2)).extent();
            assertThat(extent3.object()).isEqualTo(hotKey2.value());
            assertThat(extent3.data()).isNotEmpty();
        }

        /**
         * Tests that when all futures fail, allOfFileExtents returns all Failure results.
         * This ensures the partial failure mechanism works even in worst-case scenarios.
         */
        @Test
        public void testAllFailuresReturnAllFailureResults() {
            // Create multiple failed futures
            final ObjectKey key1 = PlainObjectKey.create("prefix", "object-1");
            final ObjectKey key2 = PlainObjectKey.create("prefix", "object-2");
            final ObjectKey key3 = PlainObjectKey.create("prefix", "object-3");
            final ByteRange range = new ByteRange(0, 10);

            final CompletableFuture<FileExtent> failedFuture1 = CompletableFuture.failedFuture(
                new RuntimeException("Failure 1")
            );
            final CompletableFuture<FileExtent> failedFuture2 = CompletableFuture.failedFuture(
                new RuntimeException("Failure 2")
            );
            final CompletableFuture<FileExtent> failedFuture3 = CompletableFuture.failedFuture(
                new RuntimeException("Failure 3")
            );

            final List<FetchPlanner.FetchRequestWithFuture> allFailedRequests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key1, range, 0L, false),
                    failedFuture1,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key2, range, 0L, false),
                    failedFuture2,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key3, range, 0L, false),
                    failedFuture3,
                    false
                )
            );

            // Call allOfFileExtents
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(allFailedRequests);

            // Verify the result completes successfully (no exception propagation)
            assertThat(resultFuture).succeedsWithin(java.time.Duration.ofSeconds(1));

            final List<FileExtentResult> result = resultFuture.join();

            // Verify all results are Failure instances
            assertThat(result).hasSize(3);
            result.forEach(r -> {
                assertThat(r).isInstanceOf(FileExtentResult.Failure.class);
                assertThat(((FileExtentResult.Failure) r).error()).isInstanceOf(RuntimeException.class);
            });
        }

        /**
         * Tests mixed success and failure with different exception types.
         * Verifies that the partial failure mechanism handles various exception types uniformly.
         */
        @Test
        public void testPartialFailureWithDifferentExceptionTypes() {
            // Create one successful extent
            final ObjectKey successKey = PlainObjectKey.create("prefix", "success-object");
            final ObjectKey failKey1 = PlainObjectKey.create("prefix", "fail-object-1");
            final ObjectKey failKey2 = PlainObjectKey.create("prefix", "fail-object-2");
            final ObjectKey failKey3 = PlainObjectKey.create("prefix", "fail-object-3");
            final ByteRange range = new ByteRange(0, 10);
            final FileExtent successExtent = FileFetchJob.createFileExtent(
                successKey, range, ByteBuffer.allocate(10)
            );

            // Create futures with different exception types
            final CompletableFuture<FileExtent> successFuture = CompletableFuture.completedFuture(successExtent);
            final CompletableFuture<FileExtent> rejectedExecutionFuture = CompletableFuture.failedFuture(
                new java.util.concurrent.RejectedExecutionException("Executor queue full")
            );
            final CompletableFuture<FileExtent> storageBackendFuture = CompletableFuture.failedFuture(
                new StorageBackendException("S3 error")
            );
            final CompletableFuture<FileExtent> genericFuture = CompletableFuture.failedFuture(
                new IllegalStateException("Unexpected error")
            );

            final List<FetchPlanner.FetchRequestWithFuture> mixedRequests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(successKey, range, 0L, false),
                    successFuture,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(failKey1, range, 0L, false),
                    rejectedExecutionFuture,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(failKey2, range, 0L, false),
                    storageBackendFuture,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(failKey3, range, 0L, false),
                    genericFuture,
                    false
                )
            );

            // Call allOfFileExtents
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(mixedRequests);

            // Verify the result completes successfully
            assertThat(resultFuture).succeedsWithin(java.time.Duration.ofSeconds(1));

            final List<FileExtentResult> result = resultFuture.join();

            // Verify we have all results
            assertThat(result).hasSize(4);

            // First should be successful
            assertThat(result.get(0)).isInstanceOf(FileExtentResult.Success.class);
            final FileExtent extent0 = ((FileExtentResult.Success) result.get(0)).extent();
            assertThat(extent0.object()).isEqualTo(successKey.value());
            assertThat(extent0.data()).isNotEmpty();

            // Rest should be Failure results
            for (int i = 1; i < 4; i++) {
                assertThat(result.get(i)).isInstanceOf(FileExtentResult.Failure.class);
            }
        }

        /**
         * Tests that order is preserved even with partial failures.
         * This is critical for FetchCompleter to correctly map extents to partitions.
         */
        @Test
        public void testPartialFailurePreservesOrder() {
            // Create extents with identifiable data
            final ObjectKey key1 = PlainObjectKey.create("prefix", "object-1");
            final ObjectKey key2 = PlainObjectKey.create("prefix", "object-2");
            final ObjectKey key3 = PlainObjectKey.create("prefix", "object-3");
            final ObjectKey key4 = PlainObjectKey.create("prefix", "object-4");

            final ByteRange range = new ByteRange(0, 10);
            final FileExtent extent1 = FileFetchJob.createFileExtent(key1, range, ByteBuffer.allocate(10));
            final FileExtent extent3 = FileFetchJob.createFileExtent(key3, range, ByteBuffer.allocate(10));

            // Create pattern: success, failure, success, failure
            final CompletableFuture<FileExtent> future1 = CompletableFuture.completedFuture(extent1);
            final CompletableFuture<FileExtent> future2 = CompletableFuture.failedFuture(new RuntimeException("Failed"));
            final CompletableFuture<FileExtent> future3 = CompletableFuture.completedFuture(extent3);
            final CompletableFuture<FileExtent> future4 = CompletableFuture.failedFuture(new RuntimeException("Failed"));

            final List<FetchPlanner.FetchRequestWithFuture> orderedRequests = List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key1, range, 0L, false),
                    future1,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key2, range, 0L, false),
                    future2,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key3, range, 0L, false),
                    future3,
                    false
                ),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(key4, range, 0L, false),
                    future4,
                    false
                )
            );

            // Call allOfFileExtents
            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(orderedRequests);

            final List<FileExtentResult> result = resultFuture.join();

            // Verify order: success at 0, failure at 1, success at 2, failure at 3
            assertThat(result).hasSize(4);
            assertThat(result.get(0)).isInstanceOf(FileExtentResult.Success.class);
            assertThat(((FileExtentResult.Success) result.get(0)).extent().object()).isEqualTo(key1.value());

            assertThat(result.get(1)).isInstanceOf(FileExtentResult.Failure.class);

            assertThat(result.get(2)).isInstanceOf(FileExtentResult.Success.class);
            assertThat(((FileExtentResult.Success) result.get(2)).extent().object()).isEqualTo(key3.value());

            assertThat(result.get(3)).isInstanceOf(FileExtentResult.Failure.class);
        }

        @Test
        public void testCountsOnlyCacheBypassingBytes() {
            final ObjectKey cachedKey = PlainObjectKey.create("prefix", "cached-object");
            final ObjectKey coldKey = PlainObjectKey.create("prefix", "cold-object");

            final List<FetchPlanner.FetchRequestWithFuture> requests = List.of(
                requestWithExtent(cachedKey, 10, false),
                requestWithExtent(coldKey, 30, true)
            );

            allOfFileExtents(requests).join();

            verify(fetchMetrics).recordLaggingObjectBytes(30L);
            // Only the cache-bypassing extent counts against the broker-wide in-flight budget
            verify(fetchMetrics).addInFlightLaggingObjectBytes(30L);
        }

        @Test
        public void testCachedFetchCountsNoBytes() {
            final ObjectKey cachedKey = PlainObjectKey.create("prefix", "cached-object");

            allOfFileExtents(List.of(requestWithExtent(cachedKey, 10, false))).join();

            verify(fetchMetrics, never()).recordLaggingObjectBytes(anyLong());
            verify(fetchMetrics, never()).addInFlightLaggingObjectBytes(anyLong());
        }

        /** The point of charging on arrival: a payload is on the gauge while the request collects the rest. */
        @Test
        public void testAnArrivedPayloadIsChargedWhileTheRequestStillFetches() {
            final ObjectKey arrivedKey = PlainObjectKey.create("prefix", "arrived-object");
            final ObjectKey pendingKey = PlainObjectKey.create("prefix", "pending-object");
            final ByteRange range = new ByteRange(0, 30);
            final CompletableFuture<FileExtent> pending = new CompletableFuture<>();

            final CompletableFuture<List<FileExtentResult>> phase = allOfFileExtents(List.of(
                requestWithExtent(arrivedKey, 20, true),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(pendingKey, range, 0L, true),
                    pending,
                    true
                )
            ));

            assertThat(phase).isNotDone();
            verify(fetchMetrics).addInFlightLaggingObjectBytes(20L);

            pending.complete(FileFetchJob.createFileExtent(pendingKey, range, ByteBuffer.allocate(30)));

            assertThat(phase).isDone();
            verify(fetchMetrics).addInFlightLaggingObjectBytes(30L);
        }

        @Test
        public void testFailedExtentCountsNoBytes() {
            final ObjectKey successKey = PlainObjectKey.create("prefix", "success-object");
            final ObjectKey failedKey = PlainObjectKey.create("prefix", "failed-object");
            final CompletableFuture<FileExtent> failing = new CompletableFuture<>();

            final CompletableFuture<List<FileExtentResult>> phase = allOfFileExtents(List.of(
                requestWithExtent(successKey, 20, true),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(failedKey, new ByteRange(0, 40), 0L, true),
                    failing,
                    false
                )
            ));
            failing.completeExceptionally(new StorageBackendException("S3 error"));
            phase.join();

            // Nothing arrived, so this request holds nothing for it: only the successful payload counts
            verify(fetchMetrics).addInFlightLaggingObjectBytes(20L);
            verify(fetchMetrics).recordLaggingObjectBytes(20L);
        }

        /** A job the pool rejected never ran, so no buffer ever existed and nothing arrived. */
        @Test
        public void testJobRejectedAtSubmissionIsNeverCharged() {
            final ObjectKey rejectedKey = PlainObjectKey.create("prefix", "rejected-object");

            allOfFileExtents(List.of(
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(rejectedKey, new ByteRange(0, 40), 0L, true),
                    CompletableFuture.failedFuture(new RejectedExecutionException("queue full")),
                    false
                )
            )).join();

            verify(fetchMetrics, never()).addInFlightLaggingObjectBytes(anyLong());
        }

        /** A caught-up consumer plans nothing to fetch; a 0 ms sample would drag the percentiles down. */
        @Test
        public void testEmptyPlanRecordsNoPhaseSample() {
            allOfFileExtents(List.of()).join();

            verify(fetchMetrics, never()).fetchDataFinished(anyLong());
        }

        @Test
        public void testPhaseDurationSpansTheSlowestExtent() {
            final ByteRange range = new ByteRange(0, 10);
            final ObjectKey fastKey = PlainObjectKey.create("prefix", "fast-object");
            final ObjectKey slowKey = PlainObjectKey.create("prefix", "slow-object");
            final CompletableFuture<FileExtent> slowFuture = new CompletableFuture<>();

            final List<FetchPlanner.FetchRequestWithFuture> requests = List.of(
                requestWithExtent(fastKey, 10, true),
                new FetchPlanner.FetchRequestWithFuture(
                    new FetchPlanner.ObjectFetchRequest(slowKey, range, 0L, true),
                    slowFuture,
                    false
                )
            );

            final CompletableFuture<List<FileExtentResult>> resultFuture = allOfFileExtents(requests);
            time.sleep(5);
            // One extent is in already, so the phase must not have been timed yet
            verify(fetchMetrics, never()).fetchDataFinished(anyLong());

            slowFuture.complete(FileFetchJob.createFileExtent(slowKey, range, ByteBuffer.allocate(10)));
            resultFuture.join();

            // The whole 5ms the slow extent took, not the fast one's zero
            verify(fetchMetrics).fetchDataFinished(5L);
        }

        /** Requested range and payload match, which is the cold path's normal case. */
        private FetchPlanner.FetchRequestWithFuture requestWithExtent(
            final ObjectKey objectKey,
            final int dataSize,
            final boolean cacheBypassing
        ) {
            return requestWithExtent(objectKey, new ByteRange(0, dataSize), dataSize, cacheBypassing);
        }

        private FetchPlanner.FetchRequestWithFuture requestWithExtent(
            final ObjectKey objectKey,
            final ByteRange requestedRange,
            final int dataSize,
            final boolean cacheBypassing
        ) {
            final FileExtent extent =
                FileFetchJob.createFileExtent(objectKey, requestedRange, ByteBuffer.allocate(dataSize));
            return new FetchPlanner.FetchRequestWithFuture(
                new FetchPlanner.ObjectFetchRequest(objectKey, requestedRange, 0L, cacheBypassing),
                CompletableFuture.completedFuture(extent),
                cacheBypassing
            );
        }
    }

    @Nested
    class InFlightObjectBytesTests {
        @Test
        public void testReleaseSubtractsEverythingCharged() {
            final Reader.InFlightObjectBytes inFlight = new Reader.InFlightObjectBytes(fetchMetrics);

            inFlight.charge(10);
            inFlight.charge(20);
            inFlight.release();

            verify(fetchMetrics).addInFlightLaggingObjectBytes(10L);
            verify(fetchMetrics).addInFlightLaggingObjectBytes(20L);
            verify(fetchMetrics).addInFlightLaggingObjectBytes(-30L);
            verifyNoMoreInteractions(fetchMetrics);
        }

        @Test
        public void testReleaseIsIdempotent() {
            final Reader.InFlightObjectBytes inFlight = new Reader.InFlightObjectBytes(fetchMetrics);

            inFlight.charge(10);
            inFlight.release();
            inFlight.release();

            verify(fetchMetrics).addInFlightLaggingObjectBytes(10L);
            verify(fetchMetrics).addInFlightLaggingObjectBytes(-10L);
            verifyNoMoreInteractions(fetchMetrics);
        }

        @Test
        public void testReleaseWithoutChargesTouchesNothing() {
            new Reader.InFlightObjectBytes(fetchMetrics).release();

            // A request served entirely from the cache is the common case; it must not write the gauge
            verifyNoInteractions(fetchMetrics);
        }
    }

    /**
     * Tests for error handling and metric recording in Reader.fetch().
     * Each test simulates different failure scenarios and verifies that
     * the appropriate exceptions are thrown and metrics are recorded.
     */
    @Nested
    class ErrorMetricTests {
        // Common test data for fetch requests
        private final Uuid topicId = Uuid.randomUuid();
        private final TopicIdPartition partition = new TopicIdPartition(topicId, 0, "test-topic");
        private final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = Map.of(
            partition,
            new FetchRequest.PartitionData(topicId, 0, 0, 1000, Optional.empty())
        );
        private final MemoryRecords records = MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord((byte[]) null));
        // Setup for successful fetch - return a proper response with single batch
        private final FindBatchResponse singleResponse = FindBatchResponse.success(
            List.of(
                new BatchInfo(
                    1L,
                    "object-key",
                    BatchMetadata.of(
                        partition,
                        0,
                        records.sizeInBytes(),
                        0,
                        0,
                        10L,
                        10L,
                        TimestampType.CREATE_TIME
                    )
                )
            ),
            0L,
            1L
        );

        private ExecutorService metadataExecutor;
        private ExecutorService dataExecutor;

        @BeforeEach
        public void setup() {
            metadataExecutor = Executors.newSingleThreadExecutor();
            dataExecutor = Executors.newSingleThreadExecutor();
        }

        @AfterEach
        public void cleanup() {
            metadataExecutor.shutdown();
            dataExecutor.shutdown();
        }

        /**
         * Tests that FindBatchesException is properly caught and metrics are recorded.
         * Exception hierarchy: FindBatchesException -> CompletionException
         */
        @Test
        public void testFindBatchesException() throws IOException {
            // Simulate control plane throwing an exception
            when(controlPlane.findBatches(anyList(), anyInt(), anyInt()))
                .thenThrow(new RuntimeException("Control plane error"));

            try (final var reader = getReader()) {
                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, fetchInfos);

                // Verify the exception is properly wrapped
                assertThatThrownBy(fetch::join)
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(FindBatchesException.class)
                    .satisfies(e -> {
                        assertThat(e.getCause()).isInstanceOf(FindBatchesException.class);
                        assertThat(e.getCause().getCause()).isInstanceOf(RuntimeException.class);
                        assertThat(e.getCause().getCause().getMessage()).isEqualTo("Control plane error");
                    });

                // Verify metrics are properly recorded
                verify(fetchMetrics).fetchFailed();
                verify(fetchMetrics).findBatchesFailed();
                verify(fetchMetrics, never()).fileFetchFailed();
                verify(fetchMetrics, never()).fetchCompleted(any());
            }
        }

        /**
         * A reported control-plane outage is not a fetch failure. FetchHandler turns it into a
         * retriable error, so counting it here would bury real failures under the outage and make
         * the failure metrics unusable for exactly as long as they matter.
         */
        @Test
        public void testControlPlaneUnavailableRecordsNoFailure() throws IOException {
            when(controlPlane.findBatches(anyList(), anyInt(), anyInt()))
                .thenThrow(new ControlPlaneUnavailableException("No diskless control plane is configured"));

            // The rate meters live in a registry shared across tests in this JVM, so measure the delta
            final long allTopicsBefore = brokerTopicStats.allTopicsStats().failedFetchRequestRate().count();
            final long topicBefore = brokerTopicStats.topicStats(partition.topic()).failedFetchRequestRate().count();

            try (final var reader = getReader()) {
                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, fetchInfos);

                // `FetchHandler` still receives the exception unwrapped, which is what lets it recognize it
                assertThatThrownBy(fetch::join)
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(ControlPlaneUnavailableException.class);

                verify(fetchMetrics, never()).fetchFailed();
                verify(fetchMetrics, never()).findBatchesFailed();
                verify(fetchMetrics, never()).fileFetchFailed();
                verify(fetchMetrics, never()).fetchCompleted(any());
                assertThat(brokerTopicStats.allTopicsStats().failedFetchRequestRate().count())
                    .isEqualTo(allTopicsBefore);
                assertThat(brokerTopicStats.topicStats(partition.topic()).failedFetchRequestRate().count())
                    .isEqualTo(topicBefore);
            }
        }

        /**
         * Tests that FileFetchException is properly handled with partial failure support.
         * With partial failure handling, exceptions are caught and converted to Failure results,
         * resulting in KAFKA_STORAGE_ERROR responses that allow consumers to retry.
         * <p>
         * Exception flow: StorageBackendException -> FileFetchException -> allOfFileExtents counts and logs it
         * -> Failure -> KAFKA_STORAGE_ERROR
         */
        @Test
        public void testFileFetchException() throws Exception {
            // Setup for successful fetch - return a proper response with single batch
            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(singleResponse));

            // Simulate fetcher failing and throwing an exception
            when(objectFetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                .thenThrow(new StorageBackendException("Storage backend error"));

            try (final var reader = getReader()) {
                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, fetchInfos);

                // Verify fetch completes successfully (partial failure handling)
                final Map<TopicIdPartition, FetchPartitionData> result = fetch.join();

                // Verify partition returns KAFKA_STORAGE_ERROR (from empty FileExtent)
                assertThat(result).hasSize(1);
                final FetchPartitionData data = result.get(partition);
                assertThat(data.error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);
                assertThat(data.records.records()).isEmpty();

                // The request as a whole succeeds, so FileFetchErrorRate counts the failed extent and
                // FetchErrorRate stays flat.
                verify(fetchMetrics).fileFetchFailed();
                verify(fetchMetrics, never()).fetchFailed();
                verify(fetchMetrics, never()).findBatchesFailed();
                verify(fetchMetrics).fetchCompleted(any());
            }
        }

        /**
         * Tests that corrupted/invalid data is handled gracefully and returns KAFKA_STORAGE_ERROR.
         * 
         * <p>With the new validation logic, when corrupted data is provided that doesn't match
         * the expected batch size, the validation detects that extents don't cover the batch range
         * and returns null early. This results in empty records being returned with KAFKA_STORAGE_ERROR
         * instead of throwing a FetchException.
         */
        @Test
        public void testFetchException() throws Exception {
            // Setup for successful fetch - return a proper response with single batch
            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(singleResponse));

            // Simulate fetcher returning invalid/corrupted data that doesn't match expected size
            final ReadableByteChannel file1Channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(file1Channel);
            // Corrupted data with size that doesn't match expected batch size
            final ByteBuffer corruptedRecords = ByteBuffer.wrap("invalid-batch-data".getBytes(StandardCharsets.UTF_8));
            when(objectFetcher.readToByteBuffer(any())).thenReturn(corruptedRecords);

            try (final var reader = getReader()) {
                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, fetchInfos);
                
                // Verify fetch completes successfully but returns KAFKA_STORAGE_ERROR
                // (validation detects incomplete batch and returns empty records)
                final Map<TopicIdPartition, FetchPartitionData> result = fetch.join();
                assertThat(result).hasSize(1);
                final FetchPartitionData data = result.get(partition);
                assertThat(data.error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);
                assertThat(data.records).isEqualTo(MemoryRecords.EMPTY);

                // Verify metrics are properly recorded
                // Note: fetchCompleted is called because the fetch itself succeeded,
                // even though the data was invalid (returned KAFKA_STORAGE_ERROR)
                verify(fetchMetrics, never()).fetchFailed();
                verify(fetchMetrics, never()).findBatchesFailed();
                verify(fetchMetrics, never()).fileFetchFailed();
                verify(fetchMetrics).fetchCompleted(any());
            }
        }

        /**
         * Tests that successful fetches properly record metrics.
         */
        @Test
        public void testSuccessfulFetchMetrics() throws Exception {
            // Setup for successful fetch - return a proper response with single batch
            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(singleResponse));

            // Simulate fetcher returning valid data
            final ReadableByteChannel file1Channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(file1Channel);
            when(objectFetcher.readToByteBuffer(any())).thenReturn(records.buffer());

            try (final var reader = getReader()) {
                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetch = reader.fetch(fetchParams, fetchInfos);
                final Map<TopicIdPartition, FetchPartitionData> result = fetch.join();
                assertThat(result)
                    .hasSize(1)
                    .hasEntrySatisfying(
                        partition,
                        data -> {
                            assertThat(data.error).isEqualTo(Errors.NONE);
                            assertThat(data.records.records()).containsAll(records.records());
                        }
                    );

                // Verify metrics are properly recorded
                verify(fetchMetrics, never()).fetchFailed();
                verify(fetchMetrics, never()).findBatchesFailed();
                verify(fetchMetrics, never()).fileFetchFailed();
                verify(fetchMetrics).fetchCompleted(any());
            }
        }
    }

    @Nested
    class FailedReadLogTests {
        private final Logger logger = mock(Logger.class);
        private final Reader.FailedReadLog log = new Reader.FailedReadLog(time, logger);
        private final FetchPlanner.ObjectFetchRequest laggingRequest = new FetchPlanner.ObjectFetchRequest(
            PlainObjectKey.create("", "lost-object"), new ByteRange(100, 50), 0L, true);
        // The chain a deleted S3 object produces on the fetch path.
        private final RuntimeException noSuchKey = new RuntimeException("The specified key does not exist.");
        private final Throwable notFound = new CompletionException(new FileFetchException(
            new KeyNotFoundException(mock(StorageBackend.class), PlainObjectKey.create("", "lost-object"), noSuchKey)));

        @Test
        public void testWarnsWithTheObjectRangePathAndRootCause() {
            log.log(laggingRequest, true, notFound);

            assertThat(warnings(1).get(0))
                .contains("lost-object", "offset=100", "size=50", "path=lagging", "cache=bypassed",
                    noSuchKey.toString(), "KAFKA_STORAGE_ERROR")
                .doesNotContain("weren't logged");
        }

        @Test
        public void testWarnsOncePerIntervalAndCountsWhatItSkipped() {
            for (int i = 0; i < 3; i++) {
                log.log(laggingRequest, true, notFound);
            }
            assertThat(warnings(1)).hasSize(1);

            time.sleep(Reader.FailedReadLog.WARN_INTERVAL_MS);
            log.log(laggingRequest, true, new RejectedExecutionException("queue full"));

            assertThat(warnings(2).get(1)).contains("queue full", "2 more failed reads weren't logged");
        }

        @Test
        public void testLogsTheStackTraceOnlyAtDebug() {
            log.log(laggingRequest, true, notFound);
            verify(logger, never()).debug(anyString(), any(Throwable.class));

            when(logger.isDebugEnabled()).thenReturn(true);
            log.log(laggingRequest, true, notFound);
            verify(logger).debug(anyString(), eq(notFound));
        }

        @Test
        public void testStopsOnACyclicCauseChain() {
            final RuntimeException first = new RuntimeException("first");
            first.initCause(new RuntimeException("second", first));

            log.log(laggingRequest, false, first);

            assertThat(warnings(1).get(0)).contains("path=lagging", "cache=used");
        }

        private List<String> warnings(final int expected) {
            final ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
            verify(logger, times(expected)).warn(messages.capture());
            return messages.getAllValues();
        }
    }

    private Reader getReader() {
        return new Reader(
            time,
            OBJECT_KEY_CREATOR,
            KEY_ALIGNMENT_STRATEGY,
            OBJECT_CACHE,
            controlPlane,
            objectFetcher,
            0,
            metadataExecutor,
            fetchDataExecutor,
            objectFetcher,
            Long.MAX_VALUE,
            0,
            laggingFetchDataExecutor,
            null, // no hedge scheduler
            0, // TTFB hedging disabled
            0, // total-time hedging disabled
            fetchMetrics,
            brokerTopicStats,
            "inkless-");
    }

    /**
     * The in-flight gauge is charged from many threads and released once, from the fetch response's
     * completion. Nothing but the shape of the future chain keeps those two in order, so assert the
     * net through a real fetch: a later stage that settles the response early would leak the gauge
     * upward while every unit test still passed.
     */
    @Nested
    class InFlightGaugeTests {
        private static final long LAGGING_THRESHOLD_MS = 1000;

        private final Uuid topicId = Uuid.randomUuid();
        private final TopicIdPartition partition = new TopicIdPartition(topicId, 0, "test-topic");
        private final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = Map.of(
            partition,
            new FetchRequest.PartitionData(topicId, 0, 0, 1000, Optional.empty())
        );
        private final MemoryRecords records =
            MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord((byte[]) null));

        private ExecutorService metadataExecutor;
        private ExecutorService fetchDataExecutor;
        private ExecutorService laggingFetchDataExecutor;

        @BeforeEach
        public void setup() {
            metadataExecutor = Executors.newSingleThreadExecutor();
            fetchDataExecutor = Executors.newSingleThreadExecutor();
            laggingFetchDataExecutor = Executors.newSingleThreadExecutor();
        }

        @AfterEach
        public void cleanup() {
            metadataExecutor.shutdown();
            fetchDataExecutor.shutdown();
            laggingFetchDataExecutor.shutdown();
        }

        @Test
        public void testGaugeNetsToZeroAfterAColdFetch() throws Exception {
            givenAnOldBatch();
            final ReadableByteChannel channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(channel);
            when(objectFetcher.readToByteBuffer(any())).thenReturn(records.buffer());

            try (final var reader = laggingReader()) {
                reader.fetch(fetchParams, fetchInfos).join();
            }

            assertThat(chargedBytes()).isNotEmpty().satisfies(charges ->
                assertThat(charges.stream().mapToLong(Long::longValue).sum()).isZero());
        }

        @Test
        public void testGaugeNetsToZeroWhenTheFetchFails() throws Exception {
            givenAnOldBatch();
            when(objectFetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                .thenThrow(new StorageBackendException("Storage backend error"));

            try (final var reader = laggingReader()) {
                reader.fetch(fetchParams, fetchInfos).join();
            }

            assertThat(chargedBytes()).isNotEmpty().satisfies(charges ->
                assertThat(charges.stream().mapToLong(Long::longValue).sum()).isZero());
        }

        private List<Long> chargedBytes() {
            final ArgumentCaptor<Long> charges = ArgumentCaptor.forClass(Long.class);
            verify(fetchMetrics, atLeastOnce()).addInFlightLaggingObjectBytes(charges.capture());
            return charges.getAllValues();
        }

        private void givenAnOldBatch() {
            final long oldTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS * 2);
            when(controlPlane.findBatches(any(), anyInt(), anyInt())).thenReturn(List.of(
                FindBatchResponse.success(List.of(
                    new BatchInfo(1L, "object-key",
                        BatchMetadata.of(partition, 0, records.sizeInBytes(), 0, 0, oldTimestamp,
                            oldTimestamp, TimestampType.CREATE_TIME))
                ), 0L, 1L)));
        }

        private Reader laggingReader() {
            return new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                0,
                metadataExecutor,
                fetchDataExecutor,
                objectFetcher,
                LAGGING_THRESHOLD_MS,
                0, // rate limiting disabled
                laggingFetchDataExecutor,
                null, // no hedge scheduler
                0, // TTFB hedging disabled
                0, // total-time hedging disabled
                fetchMetrics,
                new BrokerTopicStats(),
                "inkless-");
        }
    }

    @Nested
    class RateLimitingTests {
        private final int RATE_LIMIT_REQ_PER_SEC = 10; // Low rate limit for testing
        private final long LAGGING_THRESHOLD_MS = 1000; // 1 second threshold

        // Common test data for fetch requests
        private final Uuid topicId = Uuid.randomUuid();
        private final TopicIdPartition partition = new TopicIdPartition(topicId, 0, "test-topic");
        private final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = Map.of(
            partition,
            new FetchRequest.PartitionData(topicId, 0, 0, 1000, Optional.empty())
        );
        private final MemoryRecords records = MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord((byte[]) null));

        private ExecutorService metadataExecutor;
        private ExecutorService fetchDataExecutor;
        private ExecutorService laggingFetchDataExecutor;

        @BeforeEach
        public void setup() {
            metadataExecutor = Executors.newSingleThreadExecutor();
            fetchDataExecutor = Executors.newSingleThreadExecutor();
            laggingFetchDataExecutor = Executors.newSingleThreadExecutor();
        }

        @AfterEach
        public void cleanup() {
            metadataExecutor.shutdown();
            fetchDataExecutor.shutdown();
            laggingFetchDataExecutor.shutdown();
        }

        /**
         * Tests that rate limiting is applied when enabled and metrics are properly recorded.
         * Verifies that:
         * 1. Requests are throttled to the configured rate
         * 2. Wait time metrics include both zero-wait and non-zero-wait cases
         * 3. Lagging consumer requests are properly tracked
         */
        @Test
        public void testRateLimitingWithLoad() throws Exception {
            // Create old data (beyond lagging threshold) to trigger cold path
            final long oldTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS * 2);
            final FindBatchResponse oldResponse = FindBatchResponse.success(
                List.of(
                    new BatchInfo(
                        1L,
                        "object-key",
                        BatchMetadata.of(
                            partition,
                            0,
                            records.sizeInBytes(),
                            0,
                            0,
                            oldTimestamp,
                            oldTimestamp,
                            TimestampType.CREATE_TIME
                        )
                    )
                ),
                0L,
                1L
            );

            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(oldResponse));

            final ReadableByteChannel channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(channel);
            when(objectFetcher.readToByteBuffer(any())).thenReturn(records.buffer());

            try (final var reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                0,
                metadataExecutor,
                fetchDataExecutor,
                objectFetcher,
                LAGGING_THRESHOLD_MS,
                RATE_LIMIT_REQ_PER_SEC,
                laggingFetchDataExecutor,
                null, // no hedge scheduler
                0, // TTFB hedging disabled
                0, // total-time hedging disabled
                fetchMetrics,
                new BrokerTopicStats(),
                "inkless-")) {

                // Submit multiple requests to trigger rate limiting
                final int numRequests = RATE_LIMIT_REQ_PER_SEC * 2; // 2 seconds worth of requests
                final List<CompletableFuture<Map<TopicIdPartition, FetchPartitionData>>> futures = new ArrayList<>();

                for (int i = 0; i < numRequests; i++) {
                    futures.add(reader.fetch(fetchParams, fetchInfos));
                }

                // Wait for all requests to complete with rate limiting applied
                // 20 requests @ 10 req/s = ~2 seconds minimum
                await().atMost(5, SECONDS)
                    .pollDelay(1, SECONDS)
                    .untilAsserted(() ->
                        assertThat(CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])))
                            .isCompleted());

                // Verify lagging consumer request metrics were recorded
                verify(fetchMetrics, atLeastOnce()).recordLaggingConsumerRequest();
                // Verify rate limit wait time metrics were recorded (including zero-wait cases)
                verify(fetchMetrics, atLeastOnce()).recordRateLimitWaitTime(anyLong());
            }
        }

        /**
         * Tests that rate limiting is NOT applied when disabled (rate limit = 0).
         * Verifies that:
         * 1. Requests complete quickly without throttling
         * 2. Rate limit wait time metrics are NOT recorded
         * 3. Lagging consumer requests are still tracked
         */
        @Test
        public void testRateLimitingDisabled() throws Exception {
            // Create old data to trigger cold path
            final long oldTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS * 2);
            final FindBatchResponse oldResponse = FindBatchResponse.success(
                List.of(
                    new BatchInfo(
                        1L,
                        "object-key",
                        BatchMetadata.of(
                            partition,
                            0,
                            records.sizeInBytes(),
                            0,
                            0,
                            oldTimestamp,
                            oldTimestamp,
                            TimestampType.CREATE_TIME
                        )
                    )
                ),
                0L,
                1L
            );

            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(oldResponse));

            final ReadableByteChannel channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(channel);
            when(objectFetcher.readToByteBuffer(any())).thenReturn(records.buffer());

            try (final var reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                0,
                metadataExecutor,
                fetchDataExecutor,
                objectFetcher,
                LAGGING_THRESHOLD_MS,
                0, // Rate limiting disabled
                laggingFetchDataExecutor,
                null, // no hedge scheduler
                0, // TTFB hedging disabled
                0, // total-time hedging disabled
                fetchMetrics,
                new BrokerTopicStats(),
                "inkless-")) {

                // Submit multiple requests
                final int numRequests = RATE_LIMIT_REQ_PER_SEC * 2;
                final List<CompletableFuture<Map<TopicIdPartition, FetchPartitionData>>> futures = new ArrayList<>();

                for (int i = 0; i < numRequests; i++) {
                    futures.add(reader.fetch(fetchParams, fetchInfos));
                }

                // Verify requests complete quickly without rate limiting (within 2 seconds)
                await().atMost(2, SECONDS)
                    .untilAsserted(() ->
                        assertThat(CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])))
                            .isCompleted());

                // Verify lagging consumer request metrics were recorded
                verify(fetchMetrics, atLeastOnce()).recordLaggingConsumerRequest();
                // Verify rate limit wait time metrics were NOT recorded (rate limiting disabled)
                verify(fetchMetrics, never()).recordRateLimitWaitTime(anyLong());
            }
        }

        /**
         * Tests that when a single fetch request includes BOTH lagging and recent partitions,
         * lagging partition failures don't prevent recent partitions from returning data.
         * <p>
         * This is the critical scenario for handling mixed hot/cold workloads:
         * - Recent partitions (hot path) use cache + fetchDataExecutor
         * - Lagging partitions (cold path) use laggingFetchDataExecutor + rate limiting
         * - If lagging executor is saturated and rejects requests, those partitions return empty
         * - Recent partitions continue to work and return data
         * - Consumers can retry only the failed lagging partitions
         */
        @Test
        public void testMixedLaggingAndRecentPartitions() throws Exception {
            // Setup: Create two partitions - one recent, one lagging
            final Uuid topicId = Uuid.randomUuid();
            final TopicIdPartition recentPartition = new TopicIdPartition(topicId, 0, "test-topic");
            final TopicIdPartition laggingPartition = new TopicIdPartition(topicId, 1, "test-topic");

            // Recent partition data (within threshold)
            final long recentTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS / 2);
            final FindBatchResponse recentResponse = FindBatchResponse.success(
                List.of(
                    new BatchInfo(
                        1L,
                        "recent-object-key",
                        BatchMetadata.of(
                            recentPartition,
                            0,
                            records.sizeInBytes(),
                            0,
                            0,
                            recentTimestamp,
                            recentTimestamp,
                            TimestampType.CREATE_TIME
                        )
                    )
                ),
                0L,
                1L
            );

            // Lagging partition data (beyond threshold)
            final long laggingTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS * 2);
            final FindBatchResponse laggingResponse = FindBatchResponse.success(
                List.of(
                    new BatchInfo(
                        1L,
                        "lagging-object-key",
                        BatchMetadata.of(
                            laggingPartition,
                            0,
                            records.sizeInBytes(),
                            0,
                            0,
                            laggingTimestamp,
                            laggingTimestamp,
                            TimestampType.CREATE_TIME
                        )
                    )
                ),
                0L,
                1L
            );

            // Configure control plane to return responses in the same order as requested
            // This is critical because FindBatchesJob maps responses by index
            when(controlPlane.findBatches(anyList(), anyInt(), anyInt()))
                .thenAnswer(invocation -> {
                    @SuppressWarnings("unchecked")
                    List<FindBatchRequest> requests = invocation.getArgument(0);
                    List<FindBatchResponse> responses = new ArrayList<>();
                    
                    for (FindBatchRequest request : requests) {
                        if (request.topicIdPartition().equals(recentPartition)) {
                            responses.add(recentResponse);
                        } else if (request.topicIdPartition().equals(laggingPartition)) {
                            responses.add(laggingResponse);
                        }
                    }
                    
                    return responses;
                });

            // Setup object fetcher to succeed for all requests (hot path will use this)
            final ReadableByteChannel channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(ObjectKey.class), any(ByteRange.class))).thenReturn(channel);
            // Return a fresh buffer each time to avoid buffer exhaustion issues
            when(objectFetcher.readToByteBuffer(any())).thenAnswer(invocation -> records.buffer().duplicate());

            // Create a lagging executor and immediately shut it down - will reject all tasks
            final ExecutorService saturatedLaggingExecutor = Executors.newSingleThreadExecutor();
            saturatedLaggingExecutor.shutdownNow(); // Force immediate rejection
            
            // Use dedicated executors for this test to avoid interference
            final ExecutorService testMetadataExecutor = Executors.newSingleThreadExecutor();
            final ExecutorService testFetchDataExecutor = Executors.newSingleThreadExecutor();

            try (final var reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                0,
                testMetadataExecutor,
                testFetchDataExecutor,
                objectFetcher, // Use same fetcher for lagging to simplify test
                LAGGING_THRESHOLD_MS,
                RATE_LIMIT_REQ_PER_SEC,
                saturatedLaggingExecutor, // Saturated executor for lagging path
                null, // no hedge scheduler
                0, // TTFB hedging disabled
                0, // total-time hedging disabled
                fetchMetrics,
                new BrokerTopicStats(),
                "inkless-")) {

                // Create a fetch request with BOTH partitions
                final Map<TopicIdPartition, FetchRequest.PartitionData> mixedFetchInfos = Map.of(
                    recentPartition, new FetchRequest.PartitionData(topicId, 0, 0, 1000, Optional.empty()),
                    laggingPartition, new FetchRequest.PartitionData(topicId, 0, 0, 1000, Optional.empty())
                );

                final CompletableFuture<Map<TopicIdPartition, FetchPartitionData>> fetchFuture =
                    reader.fetch(fetchParams, mixedFetchInfos);

                // Wait for the fetch to complete
                await().atMost(3, SECONDS)
                    .untilAsserted(() -> assertThat(fetchFuture).isCompleted());

                final Map<TopicIdPartition, FetchPartitionData> result = fetchFuture.join();

                // Verify we get results for both partitions
                assertThat(result).hasSize(2);

                // Verify recent partition has data (hot path succeeded)
                assertThat(result).containsKey(recentPartition);
                final FetchPartitionData recentData = result.get(recentPartition);
                assertThat(recentData.error).isEqualTo(Errors.NONE);
                assertThat(recentData.records.records()).isNotEmpty();

                // Verify lagging partition returns KAFKA_STORAGE_ERROR (cold path rejected)
                // Empty FileExtent from rejection results in KAFKA_STORAGE_ERROR, signaling Kafka
                // to return empty response so consumer can retry only the failed partition
                assertThat(result).containsKey(laggingPartition);
                final FetchPartitionData laggingData = result.get(laggingPartition);
                assertThat(laggingData.error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);
                assertThat(laggingData.records.records()).isEmpty();

                // Verify metrics recorded both paths
                verify(fetchMetrics, atLeastOnce()).recordRecentDataRequest();
                verify(fetchMetrics, atLeastOnce()).recordLaggingConsumerRequest();
                verify(fetchMetrics, atLeastOnce()).recordLaggingConsumerRejection();
            }
        }

        /**
         * Tests that recent data requests bypass rate limiting.
         * Verifies that:
         * 1. Recent data uses hot path (cache + dataExecutor)
         * 2. Rate limiting is NOT applied to recent data
         * 3. Recent data request metrics are recorded
         */
        @Test
        public void testRecentDataBypassesRateLimiting() throws Exception {
            // Create recent data (within lagging threshold) to trigger hot path
            final long recentTimestamp = time.milliseconds() - (LAGGING_THRESHOLD_MS / 2);
            final FindBatchResponse recentResponse = FindBatchResponse.success(
                List.of(
                    new BatchInfo(
                        1L,
                        "object-key",
                        BatchMetadata.of(
                            partition,
                            0,
                            records.sizeInBytes(),
                            0,
                            0,
                            recentTimestamp,
                            recentTimestamp,
                            TimestampType.CREATE_TIME
                        )
                    )
                ),
                0L,
                1L
            );

            when(controlPlane.findBatches(any(), anyInt(), anyInt()))
                .thenReturn(List.of(recentResponse));

            final ReadableByteChannel channel = mock(ReadableByteChannel.class);
            when(objectFetcher.fetch(any(), any())).thenReturn(channel);
            when(objectFetcher.readToByteBuffer(any())).thenReturn(records.buffer());

            try (final var reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                0,
                metadataExecutor,
                fetchDataExecutor,
                objectFetcher,
                LAGGING_THRESHOLD_MS,
                RATE_LIMIT_REQ_PER_SEC,
                laggingFetchDataExecutor,
                null, // no hedge scheduler
                0, // TTFB hedging disabled
                0, // total-time hedging disabled
                fetchMetrics,
                new BrokerTopicStats(),
                "inkless-")) {

                // Submit multiple requests
                final int numRequests = RATE_LIMIT_REQ_PER_SEC * 2;
                final List<CompletableFuture<Map<TopicIdPartition, FetchPartitionData>>> futures = new ArrayList<>();

                for (int i = 0; i < numRequests; i++) {
                    futures.add(reader.fetch(fetchParams, fetchInfos));
                }

                // Verify requests complete quickly without rate limiting (within 2 seconds)
                await().atMost(2, SECONDS)
                    .untilAsserted(() ->
                        assertThat(CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])))
                            .isCompleted());

                // Verify recent data request metrics were recorded
                verify(fetchMetrics, atLeastOnce()).recordRecentDataRequest();
                // Verify lagging consumer metrics were NOT recorded (hot path)
                verify(fetchMetrics, never()).recordLaggingConsumerRequest();
                // Verify rate limit wait time metrics were NOT recorded (hot path bypasses rate limiting)
                verify(fetchMetrics, never()).recordRateLimitWaitTime(anyLong());
            }
        }
    }

    @Nested
    @MockitoSettings(strictness = Strictness.LENIENT)
    class ConsolidationColdPathTests {
        private ExecutorService consolidationDataExecutor;
        @Mock
        private ObjectFetcher coldPathFetcher;
        @Mock
        private ControlPlane coldPathControlPlane;
        @Mock
        private InklessFetchMetrics coldPathMetrics;

        @BeforeEach
        void setUp() {
            consolidationDataExecutor = Executors.newSingleThreadExecutor();
        }

        @AfterEach
        void tearDown() {
            consolidationDataExecutor.shutdownNow();
        }

        @Test
        void closeOnlyShutsFetchDataExecutorOnce() throws Exception {
            final ExecutorService metadataExec = Executors.newSingleThreadExecutor();
            // Pool-reuse config: no dedicated lagging pool + a fetcher present, so the cold path
            // reuses fetchDataExecutor and does not own it. close() must therefore shut this pool
            // down exactly once (guarded by ownsLaggingExecutor), not twice via the lagging path.
            // Spy so the shutdown count is verifiable — isShutdown() alone can't distinguish 1 from 2.
            final ExecutorService dataExec = spy(Executors.newSingleThreadExecutor());
            // try-with-resources guarantees close() runs even if the body throws.
            try (Reader ignored = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                coldPathControlPlane,
                objectFetcher,
                10,
                metadataExec,
                dataExec,
                coldPathFetcher, // cold path fetcher present
                60_000L,
                0, // no rate limit
                null, // no dedicated pool — reuse fetchDataExecutor
                null, 0, 0,
                coldPathMetrics,
                new BrokerTopicStats(),
                "consolidation-"
            )) {
                // Reader constructed; close() runs at the end of the block.
            }
            // Both executors are terminated after close.
            assertThat(metadataExec.isShutdown()).isTrue();
            assertThat(dataExec.isShutdown()).isTrue();
            // The reused pool is shut down exactly once — regresses to 2 if the ownsLaggingExecutor
            // guard in close() is dropped.
            verify(dataExec, times(1)).shutdown();
        }

        @Test
        void coldPathEnabledWithoutDedicatedPool() throws Exception {
            // Verify Reader wiring for the "reuse pool" case: a cold-path fetcher is present but no
            // dedicated lagging pool is configured, so the cold path reuses fetchDataExecutor.
            // This only checks the Reader constructs and fetches without error;
            // the full cold-path routing is tested at the FetchPlanner level (FetchPlannerTest.ColdPathTests).
            // try-with-resources guarantees close() runs even if the fetch or assertion throws,
            // so the Reader-owned metadata executor is not leaked on failure.
            try (Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                coldPathControlPlane,
                objectFetcher,
                10,
                Executors.newSingleThreadExecutor(),
                consolidationDataExecutor,
                coldPathFetcher,
                60_000L,
                0,
                null, // no dedicated pool — reuse consolidationDataExecutor
                null, 0, 0,
                coldPathMetrics,
                new BrokerTopicStats(),
                "consolidation-"
            )) {
                // Verify fetch with empty request works (basic wiring sanity)
                final var result = reader.fetch(fetchParams, Collections.emptyMap()).get(5, SECONDS);
                assertThat(result).isEmpty();
            }
        }

        @Test
        void dedicatedLaggingExecutorWithoutFetcherThrows() {
            // A dedicated lagging executor exists only to run cold-path fetches, so it is invalid
            // without a fetcher. (Guard fires before the same-instance guard even though both
            // executor slots share consolidationDataExecutor here — the missing fetcher wins.)
            assertThatThrownBy(() -> new Reader(
                time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                coldPathControlPlane, objectFetcher, 10,
                consolidationDataExecutor,   // metadataExecutor
                consolidationDataExecutor,   // fetchDataExecutor
                null,                        // laggingConsumerObjectFetcher — MISSING
                60_000L, 0,
                consolidationDataExecutor,   // laggingFetchDataExecutor — present
                null, 0, 0,
                coldPathMetrics, new BrokerTopicStats(), "consolidation-"
            )).isInstanceOf(IllegalArgumentException.class)
              .hasMessageContaining("nothing to execute");
        }

        @Test
        void consolidationFetchWithoutFetcherThrows() {
            // isConsolidationFetch=true must have a cold-path fetcher to read blobs on cache miss.
            assertThatThrownBy(() -> new Reader(
                time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                coldPathControlPlane, objectFetcher, 10,
                consolidationDataExecutor,   // metadataExecutor
                consolidationDataExecutor,   // fetchDataExecutor
                null,                        // laggingConsumerObjectFetcher — MISSING
                60_000L, 0,
                null,                        // laggingFetchDataExecutor absent, so guard 1 is skipped
                null, 0, 0,
                coldPathMetrics, new BrokerTopicStats(), "consolidation-",
                true                         // isConsolidationFetch
            )).isInstanceOf(IllegalArgumentException.class)
              .hasMessageContaining("isConsolidationFetch=true requires a lagging ObjectFetcher");
        }

        @Test
        void laggingExecutorSameInstanceAsFetchDataExecutorThrows() {
            // The dedicated lagging executor must be distinct from the hot-path executor; passing
            // the same instance would cause double-shutdown and duplicate monitoring.
            // metadataExecutor must be a distinct instance and is shut down explicitly: the
            // constructor throws before Reader takes ownership, so close() never runs on it.
            final ExecutorService metadataExecutor = Executors.newSingleThreadExecutor();
            try {
                assertThatThrownBy(() -> new Reader(
                    time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                    coldPathControlPlane, objectFetcher, 10,
                    metadataExecutor,          // metadataExecutor (distinct)
                    consolidationDataExecutor, // fetchDataExecutor
                    coldPathFetcher,           // fetcher present, so guard 1 is skipped
                    60_000L, 0,
                    consolidationDataExecutor, // laggingFetchDataExecutor == fetchDataExecutor
                    null, 0, 0,
                    coldPathMetrics, new BrokerTopicStats(), "consolidation-"
                )).isInstanceOf(IllegalArgumentException.class)
                  .hasMessageContaining("must be a distinct instance from fetchDataExecutor");
            } finally {
                metadataExecutor.shutdownNow();
            }
        }

        @Test
        void consolidationFetchDoesNotMarkClientBrokerTopicStats() throws Exception {
            final ExecutorService metadataExec = Executors.newSingleThreadExecutor();
            final BrokerTopicStats topicStats = new BrokerTopicStats();
            final Uuid topicId = Uuid.randomUuid();
            final TopicIdPartition tp0 = new TopicIdPartition(topicId, 0, "consol-topic");
            final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = Map.of(
                tp0, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024, Optional.empty())
            );
            final FetchParams params = new FetchParams(
                FetchRequest.FUTURE_LOCAL_REPLICA_ID, -1, 0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty()
            );

            final long totalBefore = topicStats.allTopicsStats().totalFetchRequestRate().count();
            final long failedBefore = topicStats.allTopicsStats().failedFetchRequestRate().count();

            try (Reader reader = new Reader(
                time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                coldPathControlPlane, objectFetcher, 10,
                metadataExec, consolidationDataExecutor,
                coldPathFetcher, 60_000L, 0, null,
                null, 0, 0,
                coldPathMetrics, topicStats, "consolidation-",
                true
            )) {
                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.success(List.of(), 0L, 0L)));
                final Map<TopicIdPartition, FetchPartitionData> ok = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(ok.get(tp0).error).isEqualTo(Errors.NONE);

                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.offsetOutOfRange(10L, 20L)));
                final Map<TopicIdPartition, FetchPartitionData> ooor = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(ooor.get(tp0).error).isEqualTo(Errors.OFFSET_OUT_OF_RANGE);

                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.kafkaStorageError()));
                final Map<TopicIdPartition, FetchPartitionData> storageErr = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(storageErr.get(tp0).error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);

                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenThrow(new RuntimeException("control plane boom"));
                assertThatThrownBy(() -> reader.fetch(params, fetchInfos).get(5, SECONDS))
                    .isInstanceOf(ExecutionException.class);

                assertThat(topicStats.allTopicsStats().totalFetchRequestRate().count()).isEqualTo(totalBefore);
                assertThat(topicStats.allTopicsStats().failedFetchRequestRate().count()).isEqualTo(failedBefore);
                assertThat(topicStats.topicStats(tp0.topic()).totalFetchRequestRate().count()).isZero();
                assertThat(topicStats.topicStats(tp0.topic()).failedFetchRequestRate().count()).isZero();
            } finally {
                topicStats.close();
            }
        }

        @Test
        void clientFetchExpectedErrorsDoNotMarkFailedFetchRequestRate() throws Exception {
            final ExecutorService metadataExec = Executors.newSingleThreadExecutor();
            final BrokerTopicStats topicStats = new BrokerTopicStats();
            final Uuid topicId = Uuid.randomUuid();
            final TopicIdPartition tp0 = new TopicIdPartition(topicId, 0, "client-ooor-topic");
            final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = Map.of(
                tp0, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024, Optional.empty())
            );
            final FetchParams params = new FetchParams(
                FetchRequest.CONSUMER_REPLICA_ID, -1, 0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty()
            );

            final long totalBefore = topicStats.allTopicsStats().totalFetchRequestRate().count();
            final long failedBefore = topicStats.allTopicsStats().failedFetchRequestRate().count();

            try (Reader reader = new Reader(
                time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                coldPathControlPlane, objectFetcher, 10,
                metadataExec, consolidationDataExecutor,
                coldPathFetcher, 60_000L, 0, null,
                null, 0, 0,
                coldPathMetrics, topicStats, "inkless-",
                false
            )) {
                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.offsetOutOfRange(10L, 20L)));
                final Map<TopicIdPartition, FetchPartitionData> ooor = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(ooor.get(tp0).error).isEqualTo(Errors.OFFSET_OUT_OF_RANGE);
                assertThat(topicStats.allTopicsStats().totalFetchRequestRate().count()).isEqualTo(totalBefore + 1);
                assertThat(topicStats.allTopicsStats().failedFetchRequestRate().count()).isEqualTo(failedBefore);
                assertThat(topicStats.topicStats(tp0.topic()).totalFetchRequestRate().count()).isEqualTo(1L);
                assertThat(topicStats.topicStats(tp0.topic()).failedFetchRequestRate().count()).isZero();

                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.unknownTopicOrPartition()));
                final Map<TopicIdPartition, FetchPartitionData> unknown = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(unknown.get(tp0).error).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
                assertThat(topicStats.allTopicsStats().totalFetchRequestRate().count()).isEqualTo(totalBefore + 2);
                assertThat(topicStats.allTopicsStats().failedFetchRequestRate().count()).isEqualTo(failedBefore);
                assertThat(topicStats.topicStats(tp0.topic()).totalFetchRequestRate().count()).isEqualTo(2L);
                assertThat(topicStats.topicStats(tp0.topic()).failedFetchRequestRate().count()).isZero();

                when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt()))
                    .thenReturn(List.of(FindBatchResponse.kafkaStorageError()));
                final Map<TopicIdPartition, FetchPartitionData> storageErr = reader.fetch(params, fetchInfos).get(5, SECONDS);
                assertThat(storageErr.get(tp0).error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);
                assertThat(topicStats.allTopicsStats().totalFetchRequestRate().count()).isEqualTo(totalBefore + 3);
                assertThat(topicStats.allTopicsStats().failedFetchRequestRate().count()).isEqualTo(failedBefore + 1);
                assertThat(topicStats.topicStats(tp0.topic()).totalFetchRequestRate().count()).isEqualTo(3L);
                assertThat(topicStats.topicStats(tp0.topic()).failedFetchRequestRate().count()).isEqualTo(1L);
            } finally {
                topicStats.close();
            }
        }

        @Test
        void consolidationFetchBoundsPhysicalObjectBytesAndReturnsEmptyNoneForDeferredPartitions() throws Exception {
            final ExecutorService metadataExec = Executors.newSingleThreadExecutor();
            final Uuid topicId = Uuid.randomUuid();
            final TopicIdPartition tp0 = new TopicIdPartition(topicId, 0, "t");
            final TopicIdPartition tp1 = new TopicIdPartition(topicId, 1, "t");
            final long oldTs = time.milliseconds() - 120_000L;

            final MemoryRecords rec0 = MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord("a".getBytes()));
            final byte[] raw0 = new byte[rec0.sizeInBytes()];
            rec0.buffer().duplicate().get(raw0);

            // tp0 reads obj-0 (`raw0.length` bytes) and tp1 reads obj-1 (2000 bytes).
            // With `params.maxBytes = 1200`, the planner admits tp0 and defers tp1.
            final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = new LinkedHashMap<>();
            fetchInfos.put(tp0, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024, Optional.empty()));
            fetchInfos.put(tp1, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024, Optional.empty()));

            when(coldPathControlPlane.findBatches(anyList(), anyInt(), anyInt())).thenReturn(List.of(
                FindBatchResponse.success(List.of(
                    new BatchInfo(1L, "obj-0", BatchMetadata.of(tp0, 0L, raw0.length, 0L, 0L, oldTs, oldTs, TimestampType.CREATE_TIME))
                ), 0L, 1L),
                FindBatchResponse.success(List.of(
                    new BatchInfo(2L, "obj-1", BatchMetadata.of(tp1, 0L, 2000, 0L, 0L, oldTs, oldTs, TimestampType.CREATE_TIME))
                ), 0L, 1L)
            ));
            final ReadableByteChannel ch0 = SizedReadableByteChannel.of(ByteBuffer.wrap(raw0));
            when(coldPathFetcher.fetch(eq(OBJECT_KEY_CREATOR.from("obj-0")), any(ByteRange.class)))
                .thenReturn(ch0);
            when(coldPathFetcher.readToByteBuffer(any())).thenReturn(ByteBuffer.wrap(raw0));

            final FetchParams params = new FetchParams(
                FetchRequest.FUTURE_LOCAL_REPLICA_ID, -1, 0L, 1, 1200, FetchIsolation.LOG_END, Optional.empty()
            );

            final BrokerTopicStats topicStats = new BrokerTopicStats();
            try (Reader reader = new Reader(
                time, OBJECT_KEY_CREATOR, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE,
                coldPathControlPlane, objectFetcher, 10,
                metadataExec, consolidationDataExecutor,
                coldPathFetcher, 60_000L, 0, null,
                null, 0, 0,
                coldPathMetrics, topicStats, "consolidation-",
                true
            )) {
                final Map<TopicIdPartition, FetchPartitionData> response = reader.fetch(params, fetchInfos).get(5, SECONDS);

                assertThat(response.get(tp0).error).isEqualTo(Errors.NONE);
                assertThat(response.get(tp0).records.sizeInBytes()).isEqualTo(raw0.length);
                assertThat(response.get(tp1).error).isEqualTo(Errors.NONE);
                assertThat(response.get(tp1).records.sizeInBytes()).isEqualTo(0);
                // The cold byte budget defers obj-1. The reader never fetches it from remote storage.
                verify(coldPathFetcher, never()).fetch(eq(OBJECT_KEY_CREATOR.from("obj-1")), any(ByteRange.class));
            } finally {
                topicStats.close();
            }
        }
    }

    @Nested
    class ConstructorValidation {
        @Test
        void poolSizeZeroWithEmptyStorageIsAccepted() throws Exception {
            // Lagging feature disabled (pool size 0, no storage): constructor accepts it without throwing.
            final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                mock(BrokerTopicStats.class),
                1, // fetchMetadataThreadPoolSize
                1, // fetchDataThreadPoolSize
                Optional.empty(),
                60_000L, // laggingConsumerThresholdMs
                0, // laggingConsumerRequestRateLimit
                0, // laggingConsumerThreadPoolSize — feature disabled
                0, // hedgeTtfbThresholdMs — disabled
                0, // hedgeTotalTimeThresholdMs — disabled
                10 // maxBatchesPerPartitionToFind
            );
            reader.close();
        }

        @Test
        void poolSizePositiveWithStorageIsAccepted() throws Exception {
            // Dedicated lagging pool (pool size > 0) with storage: constructor accepts it without throwing.
            final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                mock(BrokerTopicStats.class),
                1, // fetchMetadataThreadPoolSize
                1, // fetchDataThreadPoolSize
                Optional.of(mock(StorageBackend.class)),
                60_000L, // laggingConsumerThresholdMs
                0, // laggingConsumerRequestRateLimit
                4, // laggingConsumerThreadPoolSize — feature enabled
                0, // hedgeTtfbThresholdMs — disabled
                0, // hedgeTotalTimeThresholdMs — disabled
                10 // maxBatchesPerPartitionToFind
            );
            reader.close();
        }

        @Test
        void poolSizeZeroWithStorageIsAccepted() throws Exception {
            // Cold path reusing the data pool (pool size 0 + storage present): constructor accepts it
            // without throwing. The reuse behavior itself is verified in
            // ConsolidationColdPathTests.closeOnlyShutsFetchDataExecutorOnce, where the executor is injectable.
            final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                mock(BrokerTopicStats.class),
                1, // fetchMetadataThreadPoolSize
                1, // fetchDataThreadPoolSize
                Optional.of(mock(StorageBackend.class)),
                60_000L, // laggingConsumerThresholdMs
                0, // laggingConsumerRequestRateLimit
                0, // laggingConsumerThreadPoolSize — no dedicated pool, reuses data pool
                0, // hedgeTtfbThresholdMs — disabled
                0, // hedgeTotalTimeThresholdMs — disabled
                10 // maxBatchesPerPartitionToFind
            );
            reader.close();
        }

        @Test
        void poolSizePositiveWithEmptyStorageThrows() {
            assertThatThrownBy(() -> new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                mock(BrokerTopicStats.class),
                1, // fetchMetadataThreadPoolSize
                1, // fetchDataThreadPoolSize
                Optional.empty(), // no storage provided
                60_000L, // laggingConsumerThresholdMs
                0, // laggingConsumerRequestRateLimit
                4, // laggingConsumerThreadPoolSize — feature enabled but no storage
                0, // hedgeTtfbThresholdMs — disabled
                0, // hedgeTotalTimeThresholdMs — disabled
                10 // maxBatchesPerPartitionToFind
            )).isInstanceOf(IllegalArgumentException.class)
              .hasMessageContaining("no lagging fetch storage was provided");
        }
    }

    @Nested
    class LaggingQueueBurstProtectionTests {

        @Test
        void laggingObjectCapHandlesBoundedPartiallyFullFullAndUnboundedExecutors() throws Exception {
            // Standard 16-thread bounded executor (queue = 1600): auto staticCap = min(16*16, 800) = 256.
            final ThreadPoolExecutor standardPool = new ThreadPoolExecutor(
                16, 16, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1_600), new ThreadPoolExecutor.AbortPolicy()
            );
            try {
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, -1, 0)).isEqualTo(256);
                // Positive request rate limit bounds auto mode when tighter than poolSize * 16.
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, -1, 50)).isEqualTo(50);
                // A rate limit higher than `poolSize * 16` keeps `poolSize * 16` as the auto bound.
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, -1, 500)).isEqualTo(256);
                // An explicit positive limit takes precedence over auto sizing and rate limiting, still capped at `halfQueueCap` (800).
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, 100, 50)).isEqualTo(100);
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, 400, 0)).isEqualTo(400);
                assertThat(Reader.computeStaticLaggingObjectCap(standardPool, 1_200, 0)).isEqualTo(800);
            } finally {
                standardPool.shutdownNow();
            }

            // Small bounded queue where halfQueueCap < poolSize * 16: 4 threads, queue = 20 -> min(64, 10) = 10.
            final ThreadPoolExecutor smallPool = new ThreadPoolExecutor(
                4, 4, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(20), new ThreadPoolExecutor.AbortPolicy()
            );
            try {
                assertThat(Reader.computeStaticLaggingObjectCap(smallPool, -1, 0)).isEqualTo(10);
                assertThat(Reader.computeStaticLaggingObjectCap(smallPool, 4, 0)).isEqualTo(4);
                assertThat(Reader.computeStaticLaggingObjectCap(smallPool, 20, 0)).isEqualTo(10);
            } finally {
                smallPool.shutdownNow();
            }

            // Partially filled and completely full bounded queues adapt to live `remainingCapacity()` via Reader.
            final CountDownLatch blockWorker = new CountDownLatch(1);
            final CountDownLatch workerStarted = new CountDownLatch(1);
            final ExecutorService metaExec = Executors.newSingleThreadExecutor();
            final ExecutorService hotExec = Executors.newSingleThreadExecutor();
            final ThreadPoolExecutor busyPool = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(10), new ThreadPoolExecutor.AbortPolicy()
            );
            try (final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                1024,
                metaExec,
                hotExec,
                mock(ObjectFetcher.class),
                60_000L,
                0,
                busyPool,
                null,
                0L,
                0L,
                fetchMetrics,
                brokerTopicStats,
                "test-",
                false
            )) {
                try {
                    assertThat(reader.snapshotMaxLaggingObjects()).isEqualTo(5);
                    busyPool.execute(() -> {
                        workerStarted.countDown();
                        try {
                            blockWorker.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    assertThat(workerStarted.await(5, SECONDS)).isTrue();
                    // Queue 7 tasks -> 3 slots remain (< staticCap = min(16, 5) = 5).
                    for (int i = 0; i < 7; i++) {
                        busyPool.execute(() -> { });
                    }
                    assertThat(reader.snapshotMaxLaggingObjects()).isEqualTo(3);
                    // Fill remaining 3 slots -> 0 remain.
                    for (int i = 0; i < 3; i++) {
                        busyPool.execute(() -> { });
                    }
                    assertThat(reader.snapshotMaxLaggingObjects()).isEqualTo(0);
                } finally {
                    // Release the worker before `Reader.close()` waits for graceful executor shutdown.
                    blockWorker.countDown();
                }
            }

            // Unbounded LinkedBlockingQueue (like consolidation's data executor) returns UNBOUNDED.
            final ThreadPoolExecutor unboundedPool = new ThreadPoolExecutor(
                4, 4, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()
            );
            try {
                assertThat(Reader.computeStaticLaggingObjectCap(unboundedPool, -1, 0))
                    .isEqualTo(FetchPlanner.UNBOUNDED_LAGGING_OBJECTS);
                assertThat(Reader.computeStaticLaggingObjectCap(unboundedPool, 10, 0))
                    .isEqualTo(FetchPlanner.UNBOUNDED_LAGGING_OBJECTS);
            } finally {
                unboundedPool.shutdownNow();
            }

            // Zero-capacity SynchronousQueue (cached thread pool) returns UNBOUNDED.
            final ExecutorService cachedPool = Executors.newCachedThreadPool();
            try {
                assertThat(Reader.computeStaticLaggingObjectCap(cachedPool, -1, 0))
                    .isEqualTo(FetchPlanner.UNBOUNDED_LAGGING_OBJECTS);
            } finally {
                cachedPool.shutdownNow();
            }

            // Non-ThreadPoolExecutor returns UNBOUNDED.
            final ExecutorService nonTpe = mock(ExecutorService.class);
            assertThat(Reader.computeStaticLaggingObjectCap(nonTpe, -1, 0))
                .isEqualTo(FetchPlanner.UNBOUNDED_LAGGING_OBJECTS);
        }

        @Test
        void explicitMaxObjectsPerFetchOverrideBoundsLaggingFetchWithoutResizingPool() throws Exception {
            final ExecutorService metaExec = Executors.newSingleThreadExecutor();
            final ExecutorService hotExec = Executors.newSingleThreadExecutor();
            // 2 threads, 20-slot queue -> auto cap would be 10, explicit override narrows it to 4.
            final ThreadPoolExecutor boundedLaggingExec = new ThreadPoolExecutor(
                2, 2, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(20), new ThreadPoolExecutor.AbortPolicy()
            );
            final ObjectFetcher laggingFetcher = mock(ObjectFetcher.class);
            final long oldTs = time.milliseconds() - 120_000L;
            final MemoryRecords validRecords = MemoryRecords.withRecords(
                0L, Compression.NONE, new SimpleRecord(oldTs, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8))
            );
            final byte[] batchBytes = new byte[validRecords.sizeInBytes()];
            validRecords.buffer().duplicate().get(batchBytes);
            when(laggingFetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                .thenAnswer(inv -> SizedReadableByteChannel.of(ByteBuffer.wrap(batchBytes)));
            when(laggingFetcher.readToByteBuffer(any())).thenCallRealMethod();

            final int numPartitions = 8;
            final Uuid topicId = Uuid.randomUuid();
            final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = new LinkedHashMap<>();
            final List<FindBatchResponse> findResponses = new ArrayList<>(numPartitions);
            for (int p = 0; p < numPartitions; p++) {
                final TopicIdPartition tp = new TopicIdPartition(topicId, p, "override-topic");
                fetchInfos.put(tp, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024 * 1024, Optional.empty()));
                findResponses.add(FindBatchResponse.success(List.of(
                    new BatchInfo(
                        p + 1L,
                        "ovr-p" + p + "-b0",
                        BatchMetadata.of(tp, 0L, batchBytes.length, 0L, 0L, oldTs, oldTs, TimestampType.CREATE_TIME)
                    )
                ), 0L, 50L));
            }
            when(controlPlane.findBatches(anyList(), anyInt(), anyInt())).thenReturn(findResponses);
            final FetchParams params = new FetchParams(
                FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 50 * 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
            );

            try (final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                1024,
                metaExec,
                hotExec,
                laggingFetcher,
                60_000L,
                0,
                boundedLaggingExec,
                4,
                null,
                0L,
                0L,
                fetchMetrics,
                brokerTopicStats,
                "test-",
                false
            )) {
                assertThat(reader.snapshotMaxLaggingObjects()).isEqualTo(4);
                final Map<TopicIdPartition, FetchPartitionData> result = reader.fetch(params, fetchInfos).get(5, SECONDS);

                assertThat(result).hasSize(numPartitions);
                assertThat(result.values()).allSatisfy(d -> assertThat(d.error).isEqualTo(Errors.NONE));
                final long partitionsWithData = result.values().stream()
                    .filter(d -> d.records.sizeInBytes() > 0)
                    .count();
                assertThat(partitionsWithData).isEqualTo(4L);
            }
        }

        @Test
        void singleMultiPartitionLaggingBurstExceedingQueueCapacityCompletesWithoutRejectionsOrStorageErrors() throws Exception {
            final ExecutorService metaExec = Executors.newSingleThreadExecutor();
            final ExecutorService hotExec = Executors.newSingleThreadExecutor();
            // Bounded pool: 2 threads, 20-slot queue -> computeMaxLaggingObjects = min(32, 10, 20) = 10.
            final ThreadPoolExecutor boundedLaggingExec = new ThreadPoolExecutor(
                2, 2, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(20), new ThreadPoolExecutor.AbortPolicy()
            );
            final ObjectFetcher laggingFetcher = mock(ObjectFetcher.class);
            final long oldTs = time.milliseconds() - 120_000L;

            final MemoryRecords validRecords = MemoryRecords.withRecords(
                0L, Compression.NONE, new SimpleRecord(oldTs, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8))
            );
            final byte[] batchBytes = new byte[validRecords.sizeInBytes()];
            validRecords.buffer().duplicate().get(batchBytes);
            when(laggingFetcher.fetch(any(ObjectKey.class), any(ByteRange.class)))
                .thenAnswer(inv -> SizedReadableByteChannel.of(ByteBuffer.wrap(batchBytes)));
            when(laggingFetcher.readToByteBuffer(any())).thenCallRealMethod();

            final int numPartitions = 15;
            final int batchesPerPartition = 4; // 60 distinct cold objects = 3x queue capacity
            final Uuid topicId = Uuid.randomUuid();
            final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = new LinkedHashMap<>();
            final List<FindBatchResponse> findResponses = new ArrayList<>(numPartitions);
            long batchId = 1L;
            for (int p = 0; p < numPartitions; p++) {
                final TopicIdPartition tp = new TopicIdPartition(topicId, p, "lagging-topic");
                fetchInfos.put(tp, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024 * 1024, Optional.empty()));
                final List<BatchInfo> batches = new ArrayList<>(batchesPerPartition);
                for (int b = 0; b < batchesPerPartition; b++) {
                    batches.add(new BatchInfo(
                        batchId++,
                        "p" + p + "-b" + b,
                        BatchMetadata.of(tp, 0L, batchBytes.length, b, b, oldTs, oldTs, TimestampType.CREATE_TIME)
                    ));
                }
                findResponses.add(FindBatchResponse.success(batches, 0L, 100L));
            }
            when(controlPlane.findBatches(anyList(), anyInt(), anyInt())).thenReturn(findResponses);

            final FetchParams params = new FetchParams(
                FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 50 * 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
            );

            try (final Reader reader = new Reader(
                time,
                OBJECT_KEY_CREATOR,
                KEY_ALIGNMENT_STRATEGY,
                OBJECT_CACHE,
                controlPlane,
                objectFetcher,
                1024,
                metaExec,
                hotExec,
                laggingFetcher,
                60_000L,
                0,
                boundedLaggingExec,
                null,
                0L,
                0L,
                fetchMetrics,
                brokerTopicStats,
                "test-",
                false
            )) {
                final Map<TopicIdPartition, FetchPartitionData> result = reader.fetch(params, fetchInfos).get(5, SECONDS);

                assertThat(result).hasSize(numPartitions);
                // Zero rejections and zero `KAFKA_STORAGE_ERROR` even though 60 objects >> 20-slot queue.
                verify(fetchMetrics, times(0)).recordLaggingConsumerRejection();
                verify(fetchMetrics, times(0)).recordPartitionStorageError();
                assertThat(result.values()).allSatisfy(d -> assertThat(d.error).isEqualTo(Errors.NONE));

                long partitionsWithData = result.values().stream()
                    .filter(d -> d.records.sizeInBytes() > 0)
                    .count();
                long deferredEmptyPartitions = result.values().stream()
                    .filter(d -> d.records.sizeInBytes() == 0 && d.highWatermark == 100L)
                    .count();
                assertThat(partitionsWithData).isEqualTo(10L);
                assertThat(deferredEmptyPartitions).isEqualTo(5L);
            }
        }

        @Test
        void concurrentQueueOverflowRejectsTrailingBatchesWhileBatchZeroCommitsProgress() throws Exception {
            final ExecutorService hotExec = Executors.newSingleThreadExecutor();
            // 1 worker + 6-slot queue: holding the worker and 1 queue slot leaves 5 free slots.
            // A 4-partition x 3-batch (12-object) TOCTOU burst overflows by 7 tasks, yet round-robin
            // puts all 4 partitions' batch 0 into the first 4 free slots.
            final ThreadPoolExecutor tinyLaggingExec = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(6), new ThreadPoolExecutor.AbortPolicy()
            );
            final ObjectFetcher laggingFetcher = mock(ObjectFetcher.class);
            final long oldTs = time.milliseconds() - 120_000L;

            final byte[][] batchBytesByIdx = new byte[3][];
            for (int b = 0; b < 3; b++) {
                final MemoryRecords recs = MemoryRecords.withRecords(
                    b,
                    Compression.NONE,
                    new SimpleRecord(oldTs, ("k" + b).getBytes(StandardCharsets.UTF_8), ("v" + b).getBytes(StandardCharsets.UTF_8))
                );
                batchBytesByIdx[b] = new byte[recs.sizeInBytes()];
                recs.buffer().duplicate().get(batchBytesByIdx[b]);
            }
            when(laggingFetcher.fetch(any(ObjectKey.class), any(ByteRange.class))).thenAnswer(inv -> {
                final ObjectKey key = inv.getArgument(0);
                final int bIdx = Integer.parseInt(key.value().substring(key.value().lastIndexOf('b') + 1));
                return SizedReadableByteChannel.of(ByteBuffer.wrap(batchBytesByIdx[bIdx]));
            });
            when(laggingFetcher.readToByteBuffer(any())).thenCallRealMethod();

            final CountDownLatch releaseWorker = new CountDownLatch(1);
            final CountDownLatch workerRunning = new CountDownLatch(1);
            try {
                tinyLaggingExec.execute(() -> {
                    workerRunning.countDown();
                    try {
                        releaseWorker.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertThat(workerRunning.await(5, SECONDS)).isTrue();
                tinyLaggingExec.execute(() -> { }); // occupy 1 of 6 slots -> 5 slots remain

                final Uuid topicId = Uuid.randomUuid();
                final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = new LinkedHashMap<>();
                final Map<TopicIdPartition, FindBatchResponse> coords = new LinkedHashMap<>();
                long batchId = 1L;
                for (int p = 0; p < 4; p++) {
                    final TopicIdPartition tp = new TopicIdPartition(topicId, p, "rr-topic");
                    fetchInfos.put(tp, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024 * 1024, Optional.empty()));
                    final List<BatchInfo> batches = new ArrayList<>();
                    for (int b = 0; b < 3; b++) {
                        batches.add(new BatchInfo(
                            batchId++,
                            "p" + p + "-b" + b,
                            BatchMetadata.of(tp, 0L, batchBytesByIdx[b].length, b, b, oldTs, oldTs, TimestampType.CREATE_TIME)
                        ));
                    }
                    coords.put(tp, FindBatchResponse.success(batches, 0L, 100L));
                }

                final FetchPlanner planner = new FetchPlanner(
                    time,
                    OBJECT_KEY_CREATOR,
                    KEY_ALIGNMENT_STRATEGY,
                    OBJECT_CACHE,
                    objectFetcher,
                    hotExec,
                    laggingFetcher,
                    60_000L,
                    null,
                    tinyLaggingExec,
                    null,
                    0L,
                    0L,
                    new ConcurrentHashMap<>(),
                    coords,
                    false,
                    50L * 1024 * 1024,
                    12, // simulates simultaneous TOCTOU snapshot > 5 free slots
                    fetchMetrics
                );

                final FetchPlanner.PlannedFetch planned = planner.plan();
                releaseWorker.countDown();

                final List<FileExtentResult> extents = Reader.allOfFileExtents(
                    planned.requestsWithFutures(),
                    time,
                    fetchMetrics,
                    new Reader.InFlightObjectBytes(fetchMetrics),
                    new Reader.FailedReadLog(time, LoggerFactory.getLogger(ReaderTest.class))
                ).get(5, SECONDS);

                final Map<TopicIdPartition, FetchPartitionData> response = new FetchCompleter(
                    time,
                    OBJECT_KEY_CREATOR,
                    fetchInfos,
                    planned.batchCoordinates(),
                    extents,
                    d -> { },
                    fetchMetrics
                ).get();

                // Even though `AbortPolicy` rejects 7 of 12 tasks, round-robin puts all 4 partitions'
                // batch 0 into the first 4 free slots so every partition commits `Errors.NONE` progress
                // with zero `KAFKA_STORAGE_ERROR`.
                assertThat(response).hasSize(4);
                verify(fetchMetrics, times(7)).recordLaggingConsumerRejection();
                verify(fetchMetrics, times(0)).recordPartitionStorageError();
                assertThat(response.values()).allSatisfy(data -> {
                    assertThat(data.error).isEqualTo(Errors.NONE);
                    assertThat(data.records.sizeInBytes()).isGreaterThan(0);
                });
            } finally {
                releaseWorker.countDown();
                hotExec.shutdownNow();
                tinyLaggingExec.shutdownNow();
            }
        }

        @Test
        void saturatedLaggingQueueSubmitsSingleProbeAndTrimsRemainingPartitionsCleanly() throws Exception {
            final ExecutorService metaExec = Executors.newSingleThreadExecutor();
            final ExecutorService hotExec = Executors.newSingleThreadExecutor();
            // 1 worker + 10-slot queue -> staticCap = min(16, 5) = 5. Filling all 10 slots makes
            // `remainingCapacity() == 0` so `Reader.fetch` must submit only 1 `minOneMessage` probe.
            final ThreadPoolExecutor saturatedLaggingExec = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(10), new ThreadPoolExecutor.AbortPolicy()
            );
            final ObjectFetcher laggingFetcher = mock(ObjectFetcher.class);
            final long oldTs = time.milliseconds() - 120_000L;

            final CountDownLatch releaseWorker = new CountDownLatch(1);
            final CountDownLatch workerRunning = new CountDownLatch(1);
            try {
                saturatedLaggingExec.execute(() -> {
                    workerRunning.countDown();
                    try {
                        releaseWorker.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertThat(workerRunning.await(5, SECONDS)).isTrue();
                for (int i = 0; i < 10; i++) {
                    saturatedLaggingExec.execute(() -> { });
                }

                final int numPartitions = 5;
                final Uuid topicId = Uuid.randomUuid();
                final Map<TopicIdPartition, FetchRequest.PartitionData> fetchInfos = new LinkedHashMap<>();
                final List<FindBatchResponse> findResponses = new ArrayList<>(numPartitions);
                final List<TopicIdPartition> partitions = new ArrayList<>(numPartitions);
                for (int p = 0; p < numPartitions; p++) {
                    final TopicIdPartition tp = new TopicIdPartition(topicId, p, "saturated-topic");
                    partitions.add(tp);
                    fetchInfos.put(tp, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024 * 1024, Optional.empty()));
                    findResponses.add(FindBatchResponse.success(List.of(
                        new BatchInfo(
                            p + 1L,
                            "sat-p" + p + "-b0",
                            BatchMetadata.of(tp, 0L, 100, 0L, 0L, oldTs, oldTs, TimestampType.CREATE_TIME)
                        )
                    ), 0L, 50L));
                }
                when(controlPlane.findBatches(anyList(), anyInt(), anyInt())).thenReturn(findResponses);

                final FetchParams params = new FetchParams(
                    FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 50 * 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
                );

                try (final Reader reader = new Reader(
                    time,
                    OBJECT_KEY_CREATOR,
                    KEY_ALIGNMENT_STRATEGY,
                    OBJECT_CACHE,
                    controlPlane,
                    objectFetcher,
                    1024,
                    metaExec,
                    hotExec,
                    laggingFetcher,
                    60_000L,
                    0,
                    saturatedLaggingExec,
                    null,
                    0L,
                    0L,
                    fetchMetrics,
                    brokerTopicStats,
                    "test-",
                    false
                )) {
                    try {
                        final Map<TopicIdPartition, FetchPartitionData> result = reader.fetch(params, fetchInfos).get(5, SECONDS);

                        assertThat(result).hasSize(numPartitions);
                        // Only p0's `minOneMessage` probe hits `AbortPolicy`. Remaining partitions trim to empty `Errors.NONE`.
                        verify(fetchMetrics, times(1)).recordLaggingConsumerRejection();
                        verify(fetchMetrics, times(1)).recordPartitionStorageError();
                        assertThat(result.get(partitions.get(0)).error).isEqualTo(Errors.KAFKA_STORAGE_ERROR);
                        for (int p = 1; p < numPartitions; p++) {
                            final FetchPartitionData deferred = result.get(partitions.get(p));
                            assertThat(deferred.error).isEqualTo(Errors.NONE);
                            assertThat(deferred.records.sizeInBytes()).isZero();
                            assertThat(deferred.highWatermark).isEqualTo(50L);
                        }
                    } finally {
                        // Release the worker before `Reader.close()` waits for graceful executor shutdown.
                        releaseWorker.countDown();
                    }
                }
            } finally {
                releaseWorker.countDown();
                metaExec.shutdownNow();
                hotExec.shutdownNow();
                saturatedLaggingExec.shutdownNow();
            }
        }
    }
}
