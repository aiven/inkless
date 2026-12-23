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
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.storage.internals.log.OffsetResultHolder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import io.aiven.inkless.cache.CrossTierLogStartCache;
import io.aiven.inkless.cache.NullCrossTierLogStartCache;
import io.aiven.inkless.common.SharedState;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.ListOffsetsRequest;
import io.aiven.inkless.control_plane.ListOffsetsResponse;
import io.aiven.inkless.control_plane.MetadataView;

import static org.apache.kafka.common.requests.ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP;
import static org.apache.kafka.common.requests.ListOffsetsRequest.EARLIEST_TIMESTAMP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
class FetchOffsetHandlerTest {
    static final String TOPIC_0 = "topic0";
    static final String TOPIC_1 = "topic1";
    static final String TOPIC_CLASSIC = "topic_classic";
    static final Uuid TOPIC_ID_0 = new Uuid(0, 1);
    static final Uuid TOPIC_ID_1 = new Uuid(0, 2);
    static final TopicPartition T0P0 = new TopicPartition(TOPIC_0, 0);
    static final TopicPartition T0P1 = new TopicPartition(TOPIC_0, 1);
    static final TopicPartition T1P1 = new TopicPartition(TOPIC_1, 1);
    static final TopicIdPartition TIDP_T0P0 = new TopicIdPartition(TOPIC_ID_0, T0P0);
    static final TopicIdPartition TIDP_T0P1 = new TopicIdPartition(TOPIC_ID_0, T0P1);
    static final TopicIdPartition TIDP_T1P1 = new TopicIdPartition(TOPIC_ID_1, T1P1);

    Time time = new MockTime();
    InklessFetchOffsetMetrics metrics = new InklessFetchOffsetMetrics(time);
    CrossTierLogStartCache crossTierLogStartCache = new NullCrossTierLogStartCache();
    @Mock
    MetadataView metadataView;
    @Mock
    ControlPlane controlPlane;
    @Mock
    private ExecutorService executor;
    @Mock
    InklessFetchOffsetMetrics metricsMock;
    @Captor
    ArgumentCaptor<Runnable> runnableCaptor;

    @Test
    void mustHandle() {
        when(metadataView.isDisklessTopic(TOPIC_0)).thenReturn(true);
        when(metadataView.isDisklessTopic(TOPIC_1)).thenReturn(true);
        when(metadataView.isDisklessTopic(TOPIC_CLASSIC)).thenReturn(false);

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        assertThat(job.mustHandle(TOPIC_0)).isTrue();
        assertThat(job.mustHandle(TOPIC_1)).isTrue();
        assertThat(job.mustHandle(TOPIC_CLASSIC)).isFalse();
    }

    @Test
    void empty() {
        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);

        job.start();

        verify(executor, never()).submit((Runnable) any());
        verify(controlPlane, never()).listOffsets(any());
    }

    @Test
    void globalSuccess() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);

        when(controlPlane.listOffsets(any())).thenAnswer((invocation) -> {
            // The order may be arbitrary.
            final List<ListOffsetsRequest> requests = invocation.getArgument(0);
            return requests.stream().map(r -> {
                if (r.topicIdPartition().equals(TIDP_T0P0)) {
                    return ListOffsetsResponse.success(TIDP_T0P0, -1, 100);
                } else if (r.topicIdPartition().equals(TIDP_T0P1)) {
                    return ListOffsetsResponse.unknownServerError(TIDP_T0P1);
                } else if (r.topicIdPartition().equals(TIDP_T1P1)) {
                    return ListOffsetsResponse.success(TIDP_T1P1, -3, 200);
                } else {
                    throw new RuntimeException();
                }
            }).toList();
        });

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future1 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        final var future2 = job.add(T0P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(1));
        final var future3 = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-3));

        job.start();

        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get().exception()).isEmpty();
        assertThat(future1.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 100, Optional.of(0)));

        assertThat(future2.isDone()).isTrue();
        assertThat(future2.get().exception()).isNotEmpty();
        assertThat(future2.get().exception().get()).isInstanceOf(UnknownServerException.class);
        assertThat(future2.get().exception().get()).message().isEqualTo("The server experienced an unexpected error when processing the request.");
        assertThat(future2.get().timestampAndOffset()).isEmpty();

        assertThat(future3.isDone()).isTrue();
        assertThat(future3.get().exception()).isEmpty();
        assertThat(future3.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-3, 200, Optional.of(0)));
    }

    @Test
    void globalFailure() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);

        when(controlPlane.listOffsets(any())).thenThrow(new UnknownServerException("error"));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future1 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        final var future2 = job.add(T0P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(1));
        final var future3 = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-3));

        job.start();

        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        for (final var future : List.of(future1, future2, future3)) {
            assertThat(future.isDone()).isTrue();
            assertThat(future.get().exception()).isNotEmpty();
            assertThat(future.get().exception().get()).isInstanceOf(UnknownServerException.class);
            assertThat(future.get().exception().get()).message().isEqualTo("error");
            assertThat(future.get().timestampAndOffset()).isEmpty();
        }
    }

    @Test
    void walStartLookupGoesInTheSameCallAfterTheTimestampLookups() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(
            ListOffsetsResponse.success(TIDP_T0P0, 11000, 1000),
            ListOffsetsResponse.success(TIDP_T0P0, -1, 800)
        ));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var walStart = job.addWalStart(T0P0);
        final var timestampLookup = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(11000));

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        verify(controlPlane).listOffsets(List.of(
            new ListOffsetsRequest(TIDP_T0P0, 11000),
            new ListOffsetsRequest(TIDP_T0P0, EARLIEST_LOCAL_TIMESTAMP)
        ));
        assertThat(timestampLookup.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(11000, 1000, Optional.of(0)));
        assertThat(walStart.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 800, Optional.of(0)));
    }

    @Test
    void walStartLookupDoesNotFillTheCrossTierEarliestCache() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.isConsolidatingDisklessTopic(TOPIC_0)).thenReturn(true);
        final CrossTierLogStartCache cacheMock = mock(CrossTierLogStartCache.class);
        when(cacheMock.get(TIDP_T0P0)).thenReturn(null);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(
            ListOffsetsResponse.success(TIDP_T0P0, -1, 100),
            ListOffsetsResponse.success(TIDP_T0P0, -1, 800)
        ));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, cacheMock, executor, time, metrics);
        final var earliest = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(EARLIEST_TIMESTAMP));
        final var walStart = job.addWalStart(T0P0);

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(earliest.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 100, Optional.of(0)));
        assertThat(walStart.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 800, Optional.of(0)));
        verify(cacheMock).put(TIDP_T0P0, 100L);
        verify(cacheMock, never()).put(TIDP_T0P0, 800L);
    }

    @Test
    void walStartOnlyJobQueriesTheControlPlane() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(ListOffsetsResponse.success(TIDP_T0P0, -1, 800)));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var walStart = job.addWalStart(T0P0);

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(walStart.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 800, Optional.of(0)));
    }

    @Test
    void controlPlaneFailureFailsWalStartLookups() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenThrow(new UnknownServerException("error"));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var timestampLookup = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(5));
        final var walStart = job.addWalStart(T0P0);

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        for (final var future : List.of(timestampLookup, walStart)) {
            assertThat(future.get().exception()).containsInstanceOf(UnknownServerException.class);
        }
    }

    @Test
    void responseCountMismatchFailsEveryLookup() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(ListOffsetsResponse.success(TIDP_T0P0, 5, 1000)));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var timestampLookup = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(5));
        final var walStart = job.addWalStart(T0P0);

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        for (final var future : List.of(timestampLookup, walStart)) {
            assertThat(future.get().exception()).containsInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void responseForAnotherPartitionFailsEveryLookup() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);
        // The responses come back in the reverse order of the requests.
        when(controlPlane.listOffsets(any())).thenAnswer(invocation -> {
            final List<ListOffsetsRequest> requests = new ArrayList<>(invocation.<List<ListOffsetsRequest>>getArgument(0));
            Collections.reverse(requests);
            return requests.stream()
                .map(r -> ListOffsetsResponse.success(r.topicIdPartition(), 5, 1000))
                .toList();
        });

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var lookup0 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(5));
        final var lookup1 = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(5));

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        for (final var future : List.of(lookup0, lookup1)) {
            assertThat(future.get().exception()).containsInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void unavailableControlPlaneFailsRetriably() throws ExecutionException, InterruptedException {
        // AvailabilityGatedControlPlane fast-fails without opening a connection, so there is no
        // pre-check here: the job always calls the control plane and this is the only place
        // unavailability is discovered.
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenThrow(
            new ControlPlaneUnavailableException("No diskless control plane is configured"));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));

        job.start();

        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        verify(controlPlane).listOffsets(any());
        assertThat(future.isDone()).isTrue();
        assertThat(future.get().exception()).isNotEmpty();
        assertThat(future.get().exception().get()).isInstanceOf(KafkaStorageException.class);
        assertThat(future.get().timestampAndOffset()).isEmpty();
    }

    @Test
    void crossTierEarliestCacheHitSkipsControlPlane() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.isConsolidatingDisklessTopic(TOPIC_0)).thenReturn(true);

        final CrossTierLogStartCache cacheMock = mock(CrossTierLogStartCache.class);
        when(cacheMock.get(TIDP_T0P0)).thenReturn(123L);

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, cacheMock, executor, time, metrics);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(EARLIEST_TIMESTAMP));

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(future.isDone()).isTrue();
        assertThat(future.get().exception()).isEmpty();
        assertThat(future.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 123, Optional.of(0)));
        // The cache served the value, so the control plane is never queried and nothing is re-cached.
        verify(controlPlane, never()).listOffsets(any());
        verify(cacheMock, never()).put(any(), anyLong());
    }

    @Test
    void crossTierEarliestCacheMissPopulatesCache() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.isConsolidatingDisklessTopic(TOPIC_0)).thenReturn(true);

        final CrossTierLogStartCache cacheMock = mock(CrossTierLogStartCache.class);
        when(cacheMock.get(TIDP_T0P0)).thenReturn(null);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(ListOffsetsResponse.success(TIDP_T0P0, -1, 200)));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, cacheMock, executor, time, metrics);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(EARLIEST_TIMESTAMP));

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(future.isDone()).isTrue();
        assertThat(future.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 200, Optional.of(0)));
        verify(controlPlane).listOffsets(any());
        verify(cacheMock).put(TIDP_T0P0, 200L);
    }

    @Test
    void nonConsolidatingEarliestDoesNotUseCache() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.isConsolidatingDisklessTopic(TOPIC_0)).thenReturn(false);

        final CrossTierLogStartCache cacheMock = mock(CrossTierLogStartCache.class);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(ListOffsetsResponse.success(TIDP_T0P0, -1, 5)));

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, cacheMock, executor, time, metrics);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(EARLIEST_TIMESTAMP));

        job.start();
        verify(executor).submit(runnableCaptor.capture());
        runnableCaptor.getValue().run();

        assertThat(future.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 5, Optional.of(0)));
        verify(controlPlane).listOffsets(any());
        verify(cacheMock, never()).get(any());
        verify(cacheMock, never()).put(any(), anyLong());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cancellation(final boolean cancelBeforeStart) {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);

        final Future<?> submittedFuture = mock(Future.class);
        doReturn(submittedFuture).when(executor).submit((Runnable) any());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final List<Future<Void>> handles = List.of(
            job.newCancelHandle(job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1))),
            job.newCancelHandle(job.add(T0P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(1))),
            job.newCancelHandle(job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-3))));

        if (cancelBeforeStart) {
            handles.forEach(h -> h.cancel(true));
            job.start();
        } else {
            job.start();
            handles.forEach(h -> h.cancel(true));
        }

        verify(submittedFuture).cancel(eq(true));
    }

    @Test
    void cancelOfOneLookupKeepsOtherLookups() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);
        when(controlPlane.listOffsets(any())).thenReturn(List.of(
            ListOffsetsResponse.unknownTopicOrPartition(TIDP_T0P0),
            ListOffsetsResponse.success(TIDP_T1P1, -1, 7)));

        final Future<?> submittedFuture = mock(Future.class);
        doReturn(submittedFuture).when(executor).submit(runnableCaptor.capture());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final Future<Void> deletedHandle = job.newCancelHandle(
            job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1)));
        final var liveFuture = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-1));
        final Future<Void> liveHandle = job.newCancelHandle(liveFuture);

        job.start();
        deletedHandle.cancel(false);
        verify(submittedFuture, never()).cancel(anyBoolean());
        runnableCaptor.getValue().run();

        assertThat(liveFuture.get().timestampAndOffset()).contains(new FileRecords.TimestampAndOffset(-1, 7, Optional.of(0)));
        assertThat(liveHandle.isCancelled()).isFalse();
    }

    @Test
    void cancelOfAllLookupsCancelsTask() {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        final Future<?> submittedFuture = mock(Future.class);
        doReturn(submittedFuture).when(executor).submit((Runnable) any());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final Future<Void> first = job.newCancelHandle(
            job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1)));
        final Future<Void> second = job.newCancelHandle(
            job.add(T0P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-1)));
        job.start();

        first.cancel(false);
        verify(submittedFuture, never()).cancel(anyBoolean());
        second.cancel(true);
        verify(submittedFuture).cancel(eq(true));
    }

    // The purgatory doesn't cancel a lookup that completed from the cache.
    @Test
    void cancelOfLookupsLeftOpenAfterCompletedLookupCancelsTask() {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        final Future<?> submittedFuture = mock(Future.class);
        doReturn(submittedFuture).when(executor).submit((Runnable) any());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var cachedFuture = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(EARLIEST_TIMESTAMP));
        job.newCancelHandle(cachedFuture);
        final Future<Void> stalled = job.newCancelHandle(
            job.add(T0P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-1)));
        job.start();

        cachedFuture.complete(new OffsetResultHolder.FileRecordsOrError(Optional.empty(), Optional.empty()));
        verify(submittedFuture, never()).cancel(anyBoolean());
        stalled.cancel(true);
        verify(submittedFuture).cancel(eq(true));
    }

    @Test
    void completionOfAllLookupsDoesNotCancelTask() {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        final Future<?> submittedFuture = mock(Future.class);
        doReturn(submittedFuture).when(executor).submit((Runnable) any());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        job.newCancelHandle(future);
        job.start();

        future.complete(new OffsetResultHolder.FileRecordsOrError(Optional.empty(), Optional.empty()));
        verify(submittedFuture, never()).cancel(anyBoolean());
    }

    @Test
    void topicIdNotFound() throws ExecutionException, InterruptedException {
        // Simulate a topic whose UUID cannot be resolved (returns ZERO_UUID).
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(Uuid.ZERO_UUID);

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future1 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));

        job.start();

        // Should not submit anything to the executor since enrichment failed before reaching control plane.
        verify(executor, never()).submit((Runnable) any());
        verify(controlPlane, never()).listOffsets(any());

        // All futures should be completed with an error rather than left hanging or throwing.
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get().exception()).isNotEmpty();
        assertThat(future1.get().exception().get()).isInstanceOf(RuntimeException.class);
        assertThat(future1.get().exception().get()).message().contains("Topic ID not found");
        assertThat(future1.get().timestampAndOffset()).isEmpty();
    }

    @Test
    void topicIdNotFoundMultiplePartitions() throws ExecutionException, InterruptedException {
        // First topic resolves fine, second does not — enrichment fails for the batch.
        // HashMap iteration order is non-deterministic, so TOPIC_0 stub may not be called
        // if TOPIC_1 (ZERO_UUID) is encountered first by TopicIdEnricher.
        lenient().when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(Uuid.ZERO_UUID);

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future1 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        final var future2 = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-3));

        job.start();

        verify(executor, never()).submit((Runnable) any());
        verify(controlPlane, never()).listOffsets(any());

        // All futures in the batch should be completed with the error.
        for (final var future : List.of(future1, future2)) {
            assertThat(future.isDone()).isTrue();
            assertThat(future.get().exception()).isNotEmpty();
            assertThat(future.get().exception().get()).isInstanceOf(RuntimeException.class);
            assertThat(future.get().exception().get()).message().contains("Topic ID not found");
            assertThat(future.get().timestampAndOffset()).isEmpty();
        }
    }

    @Test
    void rejectedSubmissionFailsAllFutures() throws ExecutionException, InterruptedException {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(metadataView.getTopicId(TOPIC_1)).thenReturn(TOPIC_ID_1);
        doThrow(new RejectedExecutionException("queue full")).when(executor).submit((Runnable) any());

        final FetchOffsetHandler.Job job = new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executor, time, metrics);
        final var future1 = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        final var future2 = job.add(T1P1, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(1).setTimestamp(-3));

        job.start();

        verify(controlPlane, never()).listOffsets(any());
        for (final var future : List.of(future1, future2)) {
            assertThat(future.isDone()).isTrue();
            assertThat(future.get().exception()).containsInstanceOf(TimeoutException.class);
            assertThat(future.get().exception().get().getCause()).isInstanceOf(RejectedExecutionException.class);
            assertThat(future.get().timestampAndOffset()).isEmpty();
        }
    }

    @Test
    void fullQueueRejectsOnlyTheOverflowingJob() throws Exception {
        final ExecutorService boundedExecutor = FetchOffsetHandler.createExecutor(1);
        final CountDownLatch release = new CountDownLatch(1);
        stubControlPlaneBlockedUntil(release);
        try {
            // One job runs on the worker and QUEUE_CAPACITY_PER_THREAD jobs wait in the queue.
            final int accepted = 1 + FetchOffsetHandler.QUEUE_CAPACITY_PER_THREAD;
            final List<CompletableFuture<OffsetResultHolder.FileRecordsOrError>> acceptedFutures = new ArrayList<>();
            for (int i = 0; i < accepted; i++) {
                acceptedFutures.add(startJob(boundedExecutor));
            }
            final var rejected = startJob(boundedExecutor);

            assertThat(rejected.isDone()).isTrue();
            assertThat(rejected.get().exception()).containsInstanceOf(TimeoutException.class);
            assertThat(rejected.get().exception().get().getCause()).isInstanceOf(RejectedExecutionException.class);
            verify(metricsMock).fetchOffsetRejected();
            assertThat(acceptedFutures).noneMatch(CompletableFuture::isDone);

            release.countDown();
            for (final var future : acceptedFutures) {
                assertThat(future.get(5, TimeUnit.SECONDS).timestampAndOffset()).isPresent();
            }
            verify(controlPlane, times(accepted)).listOffsets(any());
            verify(metricsMock, timeout(5000).times(accepted)).fetchOffsetCompleted(any());
        } finally {
            release.countDown();
            boundedExecutor.shutdownNow();
        }
    }

    private CompletableFuture<OffsetResultHolder.FileRecordsOrError> startJob(final ExecutorService executorToUse) {
        final FetchOffsetHandler.Job job =
            new FetchOffsetHandler.Job(metadataView, controlPlane, crossTierLogStartCache, executorToUse, time, metricsMock);
        final var future = job.add(T0P0, new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1));
        job.start();
        return future;
    }

    private void stubControlPlaneBlockedUntil(final CountDownLatch release) {
        when(metadataView.getTopicId(TOPIC_0)).thenReturn(TOPIC_ID_0);
        when(controlPlane.listOffsets(any())).thenAnswer(invocation -> {
            release.await();
            return List.of(ListOffsetsResponse.success(TIDP_T0P0, -1, 100));
        });
    }

    @Test
    void closeShutdownsExecutorService() throws IOException, InterruptedException {
        when(executor.awaitTermination(5, TimeUnit.SECONDS)).thenReturn(true);

        final InklessFetchOffsetMetrics metricsToClose = new InklessFetchOffsetMetrics(time);
        final FetchOffsetHandler handler = new FetchOffsetHandler(mock(SharedState.class), executor, time, metricsToClose);

        handler.close();

        verify(executor).shutdown();
        verify(executor).awaitTermination(5, TimeUnit.SECONDS);
    }
}
