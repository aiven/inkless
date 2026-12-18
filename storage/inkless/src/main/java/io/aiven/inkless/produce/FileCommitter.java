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

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.ThreadUtils;

import com.groupcdg.pitest.annotations.DoNotMutate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import io.aiven.inkless.TimeUtils;
import io.aiven.inkless.cache.BatchCoordinateCache;
import io.aiven.inkless.cache.KeyAlignmentStrategy;
import io.aiven.inkless.cache.ObjectCache;
import io.aiven.inkless.common.InklessThreadFactory;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.common.metrics.ThreadPoolMonitor;
import io.aiven.inkless.control_plane.CommitBatchResponse;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.storage_backend.common.StorageBackend;

/**
 * The file committer.
 *
 * <p>It uploads files concurrently, but commits them to the control plane sequentially.
 *
 * <h2>Thread Pool Lifecycle</h2>
 * <p>This class manages three thread pools for upload, commit, and cache storage operations.
 * The pools are created during construction and must be shut down via {@link #close()}.
 *
 * <p><b>Design Note:</b> Thread pools are created in the constructor arguments before delegation.
 * If construction fails after pool creation (e.g., due to invalid arguments), the pools may leak.
 * This is acceptable because:
 * <ul>
 *   <li>This is a broker startup component - construction failure prevents broker startup</li>
 *   <li>The JVM would exit anyway, cleaning up all threads</li>
 *   <li>Failure scenarios are low-probability edge cases (null arguments, OOM)</li>
 * </ul>
 * <p>Arguments are validated early in the delegated constructor to fail-fast before
 * any significant work is done with the thread pools.
 */
class FileCommitter implements Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileCommitter.class);
    private static final long EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS = 30;
    // Healthy commits keep only a file or two uploaded and waiting, and heavier traffic makes the
    // writer grow its files rather than rotate them more often. A backlog of several uploaded files
    // per upload thread therefore means commits have stopped keeping up. Files still uploading don't
    // count, so slow object storage alone never refuses writes.
    static final int MAX_FILES_AWAITING_COMMIT_PER_UPLOAD_THREAD = 2;

    private final FileCommitterMetrics metrics;

    private final Lock lock = new ReentrantLock();

    private final int brokerId;
    private final ControlPlane controlPlane;
    private final ObjectKeyCreator objectKeyCreator;
    private final StorageBackend storage;
    private final KeyAlignmentStrategy keyAlignmentStrategy;
    private final ObjectCache objectCache;
    private final BatchCoordinateCache batchCoordinateCache;
    private final Time time;
    private final int maxFileUploadAttempts;
    private final Duration fileUploadRetryBackoff;
    private final ExecutorService executorServiceUpload;
    private final ExecutorService executorServiceCommit;
    private final ExecutorService executorServiceCacheStore;
    private ThreadPoolMonitor threadPoolMonitor;

    private final AtomicInteger totalFilesInProgress = new AtomicInteger(0);
    private final AtomicInteger totalBytesInProgress = new AtomicInteger(0);
    private final AtomicInteger filesAwaitingCommit = new AtomicInteger(0);
    private final int maxFilesAwaitingCommit;

    @DoNotMutate
    FileCommitter(final int brokerId,
                  final ControlPlane controlPlane,
                  final ObjectKeyCreator objectKeyCreator,
                  final StorageBackend storage,
                  final KeyAlignmentStrategy keyAlignmentStrategy,
                  final ObjectCache objectCache,
                  final BatchCoordinateCache batchCoordinateCache,
                  final Time time,
                  final int maxFileUploadAttempts,
                  final Duration fileUploadRetryBackoff,
                  final int fileUploaderThreadPoolSize) {
        this(brokerId, controlPlane, objectKeyCreator, storage, keyAlignmentStrategy, objectCache, batchCoordinateCache, time, maxFileUploadAttempts, fileUploadRetryBackoff,
            Executors.newFixedThreadPool(fileUploaderThreadPoolSize, new InklessThreadFactory("inkless-file-uploader-", false)),
            // It must be single-thread to preserve the commit order.
            Executors.newSingleThreadExecutor(new InklessThreadFactory("inkless-file-committer-", false)),
            // Reuse the same thread pool size as uploads, as there are no more concurrency expected to handle
            Executors.newFixedThreadPool(fileUploaderThreadPoolSize, new InklessThreadFactory("inkless-file-cache-store-", false)),
            new FileCommitterMetrics(time),
            MAX_FILES_AWAITING_COMMIT_PER_UPLOAD_THREAD * fileUploaderThreadPoolSize
        );
    }

    // Visible for testing
    FileCommitter(final int brokerId,
                  final ControlPlane controlPlane,
                  final ObjectKeyCreator objectKeyCreator,
                  final StorageBackend storage,
                  final KeyAlignmentStrategy keyAlignmentStrategy,
                  final ObjectCache objectCache,
                  final BatchCoordinateCache batchCoordinateCache,
                  final Time time,
                  final int maxFileUploadAttempts,
                  final Duration fileUploadRetryBackoff,
                  final ExecutorService executorServiceUpload,
                  final ExecutorService executorServiceCommit,
                  final ExecutorService executorServiceCacheStore,
                  final FileCommitterMetrics metrics,
                  final int maxFilesAwaitingCommit) {
        this.brokerId = brokerId;
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane cannot be null");
        this.objectKeyCreator = Objects.requireNonNull(objectKeyCreator, "objectKeyCreator cannot be null");
        this.storage = Objects.requireNonNull(storage, "storage cannot be null");
        this.objectCache = Objects.requireNonNull(objectCache, "objectCache cannot be null");
        this.batchCoordinateCache = Objects.requireNonNull(batchCoordinateCache, "batchCoordinateCache cannot be null");
        this.keyAlignmentStrategy = Objects.requireNonNull(keyAlignmentStrategy, "keyAlignmentStrategy cannot be null");
        this.time = Objects.requireNonNull(time, "time cannot be null");
        if (maxFileUploadAttempts <= 0) {
            throw new IllegalArgumentException("maxFileUploadAttempts must be positive");
        }
        this.maxFileUploadAttempts = maxFileUploadAttempts;
        this.fileUploadRetryBackoff = Objects.requireNonNull(fileUploadRetryBackoff,
            "fileUploadRetryBackoff cannot be null");
        this.executorServiceUpload = Objects.requireNonNull(executorServiceUpload,
            "executorServiceUpload cannot be null");
        this.executorServiceCommit = Objects.requireNonNull(executorServiceCommit,
            "executorServiceCommit cannot be null");
        this.executorServiceCacheStore = Objects.requireNonNull(executorServiceCacheStore,
                "executorServiceCacheStore cannot be null");
        if (maxFilesAwaitingCommit <= 0) {
            throw new IllegalArgumentException("maxFilesAwaitingCommit must be positive");
        }
        this.maxFilesAwaitingCommit = maxFilesAwaitingCommit;

        this.metrics = Objects.requireNonNull(metrics, "metrics cannot be null");
        // Can't do this in the FileCommitterMetrics constructor, so initializing this way.
        this.metrics.initTotalFilesInProgressMetric(totalFilesInProgress::get);
        this.metrics.initTotalBytesInProgressMetric(totalBytesInProgress::get);
        this.metrics.initFilesAwaitingCommitMetric(filesAwaitingCommit::get);
        try {
            this.threadPoolMonitor = new ThreadPoolMonitor("inkless-produce-uploader", executorServiceUpload);
        } catch (final Exception e) {
            // only expected to happen on tests passing other types of pools
            LOGGER.warn("Failed to create ThreadPoolMonitor for inkless-produce-uploader", e);
        }
    }

    void commit(final ClosedFile file) throws InterruptedException {
        Objects.requireNonNull(file, "file cannot be null");

        lock.lock();
        try {
            final Instant uploadAndCommitStart = TimeUtils.durationMeasurementNow(time);
            CompletableFuture<List<CommitBatchResponse>> commitFuture;
            if (file.isEmpty()) {
                // If the file is empty, skip uploading and committing, but proceed with the later steps.
                commitFuture = CompletableFuture.completedFuture(Collections.emptyList());
            } else {
                metrics.fileAdded(file.size());
                metrics.batchesAdded(file.commitBatchRequests().size());
                // Partition fan-in (distinct partitions and batches-per-partition) characterizes the
                // batch-coalescing opportunity. The requests are already grouped by topic-partition, so
                // the metric computes both in one linear pass — no extra grouping here.
                metrics.partitionFanInAdded(file.commitBatchRequests());
                totalFilesInProgress.addAndGet(1);
                totalBytesInProgress.addAndGet(file.size());

                // Start uploading and add to the commit queue (as Runnable).
                // This ensures files are uploaded in concurrently, but committed to the control plane sequentially,
                // because `executorServiceCommit` is single-threaded.
                final FileUploadJob uploadJob = FileUploadJob.createFromByteArray(
                        objectKeyCreator,
                        storage,
                        time,
                        maxFileUploadAttempts,
                        fileUploadRetryBackoff,
                        file.data(),
                        metrics::fileUploadFinished
                );
                // The file counts toward the backlog only once its object is in storage, so the count
                // tracks commits that haven't kept up rather than uploads in flight. The increment runs
                // before uploadFuture completes, and the commit job waits on uploadFuture, so the
                // decrement below always follows it.
                final AtomicBoolean uploaded = new AtomicBoolean();
                final Future<ObjectKey> uploadFuture = executorServiceUpload.submit(() -> {
                    final ObjectKey objectKey = uploadJob.call();
                    uploaded.set(true);
                    filesAwaitingCommit.incrementAndGet();
                    return objectKey;
                });

                final FileCommitJob commitJob = new FileCommitJob(
                        brokerId,
                        file,
                        uploadFuture,
                        time,
                        controlPlane,
                        storage,
                        metrics::fileCommitFinished,
                        metrics::fileCommitWaitFinished
                );
                commitFuture = CompletableFuture.supplyAsync(commitJob, executorServiceCommit)
                        .whenComplete((result, error) -> {
                            totalFilesInProgress.addAndGet(-1);
                            totalBytesInProgress.addAndGet(-file.size());
                            if (uploaded.get()) {
                                filesAwaitingCommit.decrementAndGet();
                            }
                            if (error != null) {
                                // at this point the commit has failed and need to check whether it failed on upload or commit
                                // Log a bounded summary: ClosedFile.toString() would dump every aggregated
                                // request/batch, an unbounded string on this error path.
                                LOGGER.error("Failed to commit diskless file (start={}, requests={}, batches={}, bytes={})",
                                        file.start(), file.originalRequests().size(), file.commitBatchRequests().size(), file.size(), error);
                                if (error.getCause() instanceof FileUploadException) {
                                    metrics.fileUploadFailed();
                                } else {
                                    metrics.fileCommitFailed();
                                }
                            } else {
                                // only mark as finished if everything succeeded
                                metrics.fileFinished(file.start(), uploadAndCommitStart);
                            }
                        });

                final CacheStoreJob cacheStoreJob = new CacheStoreJob(
                        time,
                        objectCache,
                        keyAlignmentStrategy,
                        file.data(),
                        uploadFuture,
                        metrics::cacheStoreFinished
                );
                executorServiceCacheStore.submit(cacheStoreJob);
            }
            commitFuture.whenComplete((commitBatchResponses, throwable) -> {
                final AppendCompleter completerJob = new AppendCompleter(file, batchCoordinateCache);
                if (commitBatchResponses != null) {
                    completerJob.finishCommitSuccessfully(commitBatchResponses);
                    metrics.writeCompleted();
                } else {
                    completerJob.finishCommitWithError();
                    metrics.writeFailed();
                }
            });
        } finally {
            lock.unlock();
        }
    }

    int totalFilesInProgress() {
        return totalFilesInProgress.get();
    }

    int totalBytesInProgress() {
        return totalBytesInProgress.get();
    }

    /**
     * Checks whether enough uploaded files are waiting on the commit thread that new writes should
     * be refused.
     *
     * <p>The count falls only when a commit settles, so this stays true for as long as the control
     * plane stops completing commits, whether it is down, unreachable, or blocked on replication.
     *
     * @return true if the files awaiting commit have reached the limit; false otherwise
     */
    boolean backlogExceeded() {
        return filesAwaitingCommit.get() >= maxFilesAwaitingCommit;
    }

    int filesAwaitingCommit() {
        return filesAwaitingCommit.get();
    }

    int maxFilesAwaitingCommit() {
        return maxFilesAwaitingCommit;
    }

    @Override
    public void close() throws IOException {
        // Reject new upload work immediately.
        executorServiceUpload.shutdown();
        // Cache is best-effort; cancel immediately rather than waiting.
        executorServiceCacheStore.shutdownNow();
        // Wait for in-flight commits to finish — each commit job internally blocks on its
        // paired uploadFuture.get(), so this also waits for the corresponding uploads.
        // Completing commits prevents orphaned files in object storage (uploaded but not registered).
        ThreadUtils.shutdownExecutorServiceQuietly(executorServiceCommit, EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        // Force-shutdown any remaining uploads that had no corresponding commit queued.
        executorServiceUpload.shutdownNow();
        metrics.close();
        if (threadPoolMonitor != null) threadPoolMonitor.close();
    }
}
