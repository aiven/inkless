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
package io.aiven.inkless.produce;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import io.aiven.inkless.cache.BatchCoordinateCache;
import io.aiven.inkless.cache.CaffeineBatchCoordinateCache;
import io.aiven.inkless.cache.FixedBlockAlignment;
import io.aiven.inkless.cache.KeyAlignmentStrategy;
import io.aiven.inkless.cache.NullCache;
import io.aiven.inkless.cache.ObjectCache;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.common.PlainObjectKey;
import io.aiven.inkless.control_plane.CommitBatchRequest;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneException;
import io.aiven.inkless.storage_backend.common.StorageBackend;
import io.aiven.inkless.storage_backend.common.StorageBackendException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
class FileCommitterTest {

    static final int BROKER_ID = 11;
    static final ObjectKey OBJECT_KEY = PlainObjectKey.create("prefix", "value");
    static final ObjectKeyCreator OBJECT_KEY_CREATOR = new ObjectKeyCreator("prefix") {
        @Override
        public ObjectKey from(String value) {
            return OBJECT_KEY;
        }

        @Override
        public ObjectKey create(String value) {
            return OBJECT_KEY;
        }
    };
    static final TopicIdPartition TID0P0 = new TopicIdPartition(Uuid.randomUuid(), 0, "t0");
    static final ClosedFile FILE = new ClosedFile(
        Instant.EPOCH,
        Map.of(1, Map.of(TID0P0, MemoryRecords.EMPTY)),
        Map.of(1, new CompletableFuture<>()),
        List.of(CommitBatchRequest.of(1, TID0P0, 0, 0, 0, 0, 0, TimestampType.CREATE_TIME)),
        Map.of(),
        new byte[10]);
    static final KeyAlignmentStrategy KEY_ALIGNMENT_STRATEGY = new FixedBlockAlignment(Integer.MAX_VALUE);
    static final ObjectCache OBJECT_CACHE = new NullCache();
    static final BatchCoordinateCache BATCH_COORDINATE_CACHE = new CaffeineBatchCoordinateCache(Duration.ofSeconds(30));
    static final int MAX_FILES_AWAITING_COMMIT = 16;

    @Mock
    ControlPlane controlPlane;
    @Mock
    StorageBackend storage;
    @Mock
    Time time;
    @Mock
    ExecutorService executorServiceUpload;
    @Mock
    ExecutorService executorServiceCommit;
    @Mock
    ExecutorService executorServiceCacheStore;
    @Mock
    FileCommitterMetrics metrics;

    @Captor
    ArgumentCaptor<Callable<ObjectKey>> uploadCallableCaptor;
    @Captor
    ArgumentCaptor<Runnable> commitRunnableCaptor;

    @Test
    @SuppressWarnings("unchecked")
    void success() throws Exception {
        doNothing()
            .when(storage).upload(eq(OBJECT_KEY), any(InputStream.class), eq((long) FILE.data().length));

        when(time.nanoseconds()).thenReturn(10_000_000L);

        final CompletableFuture<ObjectKey> uploadFuture = CompletableFuture.completedFuture(OBJECT_KEY);
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(uploadFuture);

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, MAX_FILES_AWAITING_COMMIT);

        verify(metrics).initTotalFilesInProgressMetric(any());
        verify(metrics).initTotalBytesInProgressMetric(any());

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        committer.commit(FILE);

        assertThat(committer.totalFilesInProgress()).isOne();
        assertThat(committer.totalBytesInProgress()).isEqualTo(FILE.data().length);

        verify(executorServiceUpload).submit(uploadCallableCaptor.capture());
        final Callable<ObjectKey> uploadCallable = uploadCallableCaptor.getValue();

        uploadCallable.call();

        verify(executorServiceCommit).execute(commitRunnableCaptor.capture());
        final Runnable commitRunnable = commitRunnableCaptor.getValue();

        commitRunnable.run();

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        verify(metrics).fileAdded(eq(FILE.size()));
        verify(metrics).fileUploadFinished(eq(0L));
        verify(metrics).fileCommitFinished(eq(0L));
        verify(metrics).fileFinished(eq(Instant.EPOCH), eq(Instant.ofEpochMilli(10L)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void commitFailed() throws Exception {
        doNothing()
            .when(storage).upload(eq(OBJECT_KEY), any(InputStream.class), eq((long) FILE.data().length));

        when(time.nanoseconds()).thenReturn(10_000_000L);

        final CompletableFuture<ObjectKey> uploadFuture = CompletableFuture.completedFuture(OBJECT_KEY);
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(uploadFuture);

        when(controlPlane.commitFile(any(), any(), anyInt(), anyLong(), any()))
            .thenThrow(new ControlPlaneException("error"));

        final FileCommitter committer = new FileCommitter(
            BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
            KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
            1, Duration.ofMillis(100),
            executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
            metrics, MAX_FILES_AWAITING_COMMIT);

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        committer.commit(FILE);

        assertThat(committer.totalFilesInProgress()).isOne();
        assertThat(committer.totalBytesInProgress()).isEqualTo(FILE.data().length);

        verify(executorServiceUpload).submit(uploadCallableCaptor.capture());
        final Callable<ObjectKey> uploadCallable = uploadCallableCaptor.getValue();

        uploadCallable.call();

        verify(executorServiceCommit).execute(commitRunnableCaptor.capture());
        final Runnable commitRunnable = commitRunnableCaptor.getValue();

        commitRunnable.run();

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        verify(metrics).fileAdded(eq(FILE.size()));
        verify(metrics).fileUploadFinished(eq(0L));
        verify(metrics).fileCommitFinished(eq(0L));
        verify(metrics, times(0)).fileFinished(any(), any());
        verify(metrics).fileCommitFailed();
        verify(metrics).writeFailed();
    }

    @Test
    @SuppressWarnings("unchecked")
    void uploadFailed() throws Exception {
        doNothing()
            .when(storage).upload(eq(OBJECT_KEY), any(InputStream.class), eq((long) FILE.data().length));

        when(time.nanoseconds()).thenReturn(10_000_000L);

        final CompletableFuture<ObjectKey> uploadFuture = CompletableFuture.failedFuture(new StorageBackendException("test"));
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(uploadFuture);

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, MAX_FILES_AWAITING_COMMIT);

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        committer.commit(FILE);

        assertThat(committer.totalFilesInProgress()).isOne();
        assertThat(committer.totalBytesInProgress()).isEqualTo(FILE.data().length);

        verify(executorServiceUpload).submit(uploadCallableCaptor.capture());
        final Callable<ObjectKey> uploadCallable = uploadCallableCaptor.getValue();

        uploadCallable.call();

        verify(executorServiceCommit).execute(commitRunnableCaptor.capture());
        final Runnable commitRunnable = commitRunnableCaptor.getValue();

        commitRunnable.run();

        assertThat(committer.totalFilesInProgress()).isZero();
        assertThat(committer.totalBytesInProgress()).isZero();

        verify(metrics).fileAdded(eq(FILE.size()));
        verify(metrics).fileUploadFinished(eq(0L));
        verify(metrics).fileCommitFinished(eq(0L));
        verify(metrics, times(0)).fileFinished(any(), any());
        verify(metrics).fileUploadFailed();
        verify(metrics).writeFailed();
    }

    @Test
    void closeGraceful() throws IOException, InterruptedException {
        when(executorServiceCommit.awaitTermination(30, TimeUnit.SECONDS)).thenReturn(true);

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT);

        committer.close();

        // Upload pool rejects new work immediately.
        verify(executorServiceUpload).shutdown();
        // Cache is best-effort, cancelled immediately.
        verify(executorServiceCacheStore).shutdownNow();
        // Commits are awaited (they internally wait for their paired uploads).
        verify(executorServiceCommit).awaitTermination(30, TimeUnit.SECONDS);
        // Graceful termination: no force-shutdown needed on commit pool.
        verify(executorServiceCommit, never()).shutdownNow();
        // Remaining uploads with no queued commit are force-stopped.
        verify(executorServiceUpload).shutdownNow();
        verify(metrics).close();
    }

    @Test
    void closeCommitPoolTimesOutThenTerminates() throws IOException, InterruptedException {
        // First await returns false (timeout), after shutdownNow second await succeeds.
        when(executorServiceCommit.awaitTermination(30, TimeUnit.SECONDS))
            .thenReturn(false)
            .thenReturn(true);

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT);

        committer.close();

        final InOrder commitOrder = inOrder(executorServiceCommit);
        // Commit pool: shutdown → await → timeout → shutdownNow → await again.
        commitOrder.verify(executorServiceCommit).shutdown();
        commitOrder.verify(executorServiceCommit).awaitTermination(30, TimeUnit.SECONDS);
        commitOrder.verify(executorServiceCommit).shutdownNow();
        commitOrder.verify(executorServiceCommit).awaitTermination(30, TimeUnit.SECONDS);

        verify(executorServiceUpload).shutdownNow();
        verify(metrics).close();
    }

    @Test
    void closeCommitPoolNeverTerminates() throws IOException, InterruptedException {
        // Both awaits return false — pool never terminates.
        when(executorServiceCommit.awaitTermination(30, TimeUnit.SECONDS))
            .thenReturn(false)
            .thenReturn(false);

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT);

        committer.close();

        verify(executorServiceCommit).shutdownNow();
        // Cleanup still completes despite commit pool not terminating.
        verify(executorServiceUpload).shutdownNow();
        verify(metrics).close();
    }

    @Test
    void closeInterruptedDuringAwait() throws IOException, InterruptedException {
        when(executorServiceCommit.awaitTermination(30, TimeUnit.SECONDS))
            .thenThrow(new InterruptedException("shutdown interrupted"));

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT);

        committer.close();

        // On interrupt: commit pool is force-shutdown.
        verify(executorServiceCommit).shutdownNow();
        // Rest of cleanup still runs.
        verify(executorServiceUpload).shutdownNow();
        verify(metrics).close();
        // Interrupt flag is preserved.
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void constructorInvalidArguments() {
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, null, OBJECT_KEY_CREATOR,
                storage, KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("controlPlane cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, null, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("objectKeyCreator cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, null,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("storage cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    null, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("keyAlignmentStrategy cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, null, BATCH_COORDINATE_CACHE, time,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("objectCache cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, null, time,
                100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("batchCoordinateCache cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, null,
                    100, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("time cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    0, Duration.ofMillis(1), 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("maxFileUploadAttempts must be positive");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    100, null, 8, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("fileUploadRetryBackoff cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    3, Duration.ofMillis(100),
                    null, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("executorServiceUpload cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    3, Duration.ofMillis(100),
                    executorServiceUpload, null, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("executorServiceCommit cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    3, Duration.ofMillis(100),
                    executorServiceUpload, executorServiceCommit, null, metrics, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("executorServiceCacheStore cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                    BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                    KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                    3, Duration.ofMillis(100),
                    executorServiceUpload, executorServiceCommit, executorServiceCacheStore, null, MAX_FILES_AWAITING_COMMIT))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("metrics cannot be null");
        assertThatThrownBy(() ->
            new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(1), 0, MAX_FILES_AWAITING_COMMIT)) // pool size has to be positive
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void commitNull() {
        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE,
                time, 3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore, metrics, MAX_FILES_AWAITING_COMMIT);
        assertThatThrownBy(() -> committer.commit(null))
            .isInstanceOf(NullPointerException.class)
            .hasMessage("file cannot be null");
    }

    @Test
    @SuppressWarnings("unchecked")
    void onlyUploadedFilesCountTowardTheBacklog() throws Exception {
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(CompletableFuture.completedFuture(OBJECT_KEY));

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, 2);
        verify(metrics).initFilesAwaitingCommitMetric(any());

        committer.commit(FILE);
        committer.commit(FILE);
        committer.commit(FILE);

        // Still uploading: in progress, but not part of the commit backlog.
        assertThat(committer.totalFilesInProgress()).isEqualTo(3);
        assertThat(committer.filesAwaitingCommit()).isZero();
        assertThat(committer.backlogExceeded()).isFalse();

        verify(executorServiceUpload, times(3)).submit(uploadCallableCaptor.capture());
        uploadCallableCaptor.getAllValues().get(0).call();
        uploadCallableCaptor.getAllValues().get(1).call();

        assertThat(committer.filesAwaitingCommit()).isEqualTo(2);
        assertThat(committer.backlogExceeded()).isTrue();

        verify(executorServiceCommit, times(3)).execute(commitRunnableCaptor.capture());
        commitRunnableCaptor.getAllValues().get(0).run();

        assertThat(committer.filesAwaitingCommit()).isOne();
        assertThat(committer.backlogExceeded()).isFalse();
    }

    @Test
    void commitCircuitStatusComesFromTheControlPlane() {
        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, 2);
        when(controlPlane.isCommitCircuitOpen()).thenReturn(false, true);

        assertThat(committer.commitCircuitOpen()).isFalse();
        assertThat(committer.commitCircuitOpen()).isTrue();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedUploadNeverCountsTowardTheBacklog() throws Exception {
        doThrow(new StorageBackendException("test"))
            .when(storage).upload(eq(OBJECT_KEY), any(InputStream.class), eq((long) FILE.data().length));
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(CompletableFuture.failedFuture(new StorageBackendException("test")));

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                1, Duration.ZERO,
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, 2);

        committer.commit(FILE);
        verify(executorServiceUpload).submit(uploadCallableCaptor.capture());
        assertThatThrownBy(() -> uploadCallableCaptor.getValue().call())
            .isInstanceOf(StorageBackendException.class);
        assertThat(committer.filesAwaitingCommit()).isZero();

        verify(executorServiceCommit).execute(commitRunnableCaptor.capture());
        commitRunnableCaptor.getValue().run();

        assertThat(committer.filesAwaitingCommit()).isZero();
        assertThat(committer.totalFilesInProgress()).isZero();
    }

    @Test
    void productionConstructorUsesConfiguredLimit() throws IOException {
        try (final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100), 5, 7)) {
            assertThat(committer.maxFilesAwaitingCommit()).isEqualTo(7);
        }
    }

    @Test
    void maxFilesAwaitingCommitMustNotBeNegative() {
        assertThatThrownBy(() ->
            new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, -1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("maxFilesAwaitingCommit must not be negative");
    }

    @Test
    @SuppressWarnings("unchecked")
    void zeroLimitDisablesTheGate() throws Exception {
        when(executorServiceUpload.submit(any(Callable.class)))
            .thenReturn(CompletableFuture.completedFuture(OBJECT_KEY));

        final FileCommitter committer = new FileCommitter(
                BROKER_ID, controlPlane, OBJECT_KEY_CREATOR, storage,
                KEY_ALIGNMENT_STRATEGY, OBJECT_CACHE, BATCH_COORDINATE_CACHE, time,
                3, Duration.ofMillis(100),
                executorServiceUpload, executorServiceCommit, executorServiceCacheStore,
                metrics, 0);

        committer.commit(FILE);
        verify(executorServiceUpload).submit(uploadCallableCaptor.capture());
        uploadCallableCaptor.getValue().call();

        assertThat(committer.filesAwaitingCommit()).isOne();
        assertThat(committer.backlogExceeded()).isFalse();
    }
}
