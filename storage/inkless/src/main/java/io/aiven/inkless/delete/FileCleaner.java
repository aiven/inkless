/*
 * Inkless
 * Copyright (C) 2024 - 2026 Aiven OY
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
package io.aiven.inkless.delete;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.ExponentialBackoff;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import io.aiven.inkless.TimeUtils;
import io.aiven.inkless.common.ObjectKey;
import io.aiven.inkless.common.ObjectKeyCreator;
import io.aiven.inkless.common.SharedState;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.DeleteFilesRequest;
import io.aiven.inkless.control_plane.FileToDelete;
import io.aiven.inkless.storage_backend.common.StorageBackend;
import io.aiven.inkless.storage_backend.common.StorageBackendException;

public class FileCleaner implements Runnable, Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileCleaner.class);

    final Time time;
    final ControlPlane controlPlane;
    final StorageBackend storage;
    final ObjectKeyCreator objectKeyCreator;
    final Duration retentionPeriod;
    final int maxFilesPerCycle;
    final Duration interval;
    final FileCleanerMetrics metrics;
    private final BooleanSupplier isDesignatedRunner;
    private final ExponentialBackoff errorBackoff = new ExponentialBackoff(100, 2, 60 * 1000, 0.2);

    /**
     * The counter of cleaning attempts.
     */
    private final AtomicInteger attempts = new AtomicInteger();

    // A sleep in `run()` holds a thread of the shared `KafkaScheduler`. Use a timestamp gate for
    // steady-state pacing, error backoff, and next-tick continuation on saturated backlogs.
    private volatile long nextEligibleMs;
    private boolean wasActive;

    public FileCleaner(SharedState sharedState) {
        this(
            sharedState.time(),
            sharedState.controlPlane(),
            sharedState.backgroundStorage(),
            sharedState.objectKeyCreator(),
            sharedState.config().fileCleanerRetentionPeriod(),
            sharedState.config().fileCleanerMaxFilesPerCycle(),
            sharedState.config().fileCleanerInterval(),
            () -> sharedState.metadata().isClusterMaintenanceBroker(sharedState.brokerId())
        );
    }

    // package-private constructor for testing
    FileCleaner(Time time,
                ControlPlane controlPlane,
                StorageBackend storage,
                ObjectKeyCreator objectKeyCreator,
                Duration retentionPeriod,
                int maxFilesPerCycle,
                Duration interval,
                BooleanSupplier isDesignatedRunner) {
        this.time = time;
        this.controlPlane = controlPlane;
        this.storage = storage;
        this.objectKeyCreator = objectKeyCreator;
        this.retentionPeriod = retentionPeriod;
        this.maxFilesPerCycle = maxFilesPerCycle;
        this.interval = Objects.requireNonNull(interval, "interval cannot be null");
        this.isDesignatedRunner = Objects.requireNonNull(isDesignatedRunner, "isDesignatedRunner cannot be null");
        this.metrics = new FileCleanerMetrics(time, this.isDesignatedRunner);
    }

    @Override
    public void run() {
        // Gate before pacing and backoff so a demoted broker clears stale state immediately
        // instead of holding an old timestamp across leadership changes.
        if (!isDesignatedRunner.getAsBoolean()) {
            if (wasActive) {
                LOGGER.info("Yielded cluster maintenance role for file cleaning");
                wasActive = false;
            }
            attempts.set(0);
            nextEligibleMs = 0;
            metrics.recordFileCleanerStandby();
            return;
        }
        if (!wasActive) {
            LOGGER.info("Assumed cluster maintenance role for file cleaning");
            wasActive = true;
        }
        if (time.milliseconds() < nextEligibleMs) {
            return;
        }
        try {
            final var now = TimeUtils.now(time);

            final Instant markedBefore = now.minus(retentionPeriod);
            // One row beyond the cap distinguishes a saturated cycle from an exactly-full one. The add
            // saturates: at MAX_VALUE there is no room for the probe, and overflowing to a negative
            // limit would read as unbounded and remove the cap the operator asked for.
            final int queryLimit = maxFilesPerCycle > 0 && maxFilesPerCycle < Integer.MAX_VALUE
                ? maxFilesPerCycle + 1
                : maxFilesPerCycle;
            final List<FileToDelete> fetched = controlPlane.getFilesToDelete(markedBefore, queryLimit);
            final boolean saturated = maxFilesPerCycle > 0 && fetched.size() > maxFilesPerCycle;
            final List<FileToDelete> filesToDelete = saturated ? fetched.subList(0, maxFilesPerCycle) : fetched;
            final Set<String> objectKeyPaths = filesToDelete.stream()
                .map(FileToDelete::objectKey)
                .collect(Collectors.toSet());
            int deletedCount = 0;
            if (objectKeyPaths.isEmpty()) {
                LOGGER.debug("No files to delete this cycle");
            } else {
                if (saturated) {
                    metrics.recordFileCleanerCycleSaturated();
                    LOGGER.info("Running file cleaner: deleting {} files (per-cycle cap reached, more remain)",
                        objectKeyPaths.size());
                } else {
                    LOGGER.info("Running file cleaner: deleting {} files", objectKeyPaths.size());
                }
                metrics.recordFileCleanerStart();
                deletedCount = TimeUtils.measureDurationMs(time,
                    () -> cleanFiles(objectKeyPaths),
                    metrics::recordFileCleanerTotalTime);
                LOGGER.info("File cleaner deleted {} of {} files", deletedCount, objectKeyPaths.size());
            }

            attempts.set(0);
            metrics.recordFileCleanerCycleSucceeded();
            // Continue draining on the next scheduler tick when a backlog hit the cap and deleted
            // files. If storage confirmed zero deletes, wait the full interval to avoid spinning.
            nextEligibleMs = (saturated && deletedCount > 0) ? 0 : time.milliseconds() + interval.toMillis();
        } catch (final ControlPlaneUnavailableException e) {
            // Let the caller (ReplicaManager.runIfControlPlaneAvailable) catch this and skip
            // quietly.
            throw e;
        } catch (final Exception e) {
            metrics.recordFileCleanerError();
            final long backoff = errorBackoff.backoff(attempts.incrementAndGet());
            nextEligibleMs = time.milliseconds() + backoff;
            LOGGER.error("Error while deleting files, skipping ticks for the next {}", Duration.ofMillis(backoff), e);
        }
    }

    private int cleanFiles(Set<String> objectKeyPaths) throws StorageBackendException {
        final Set<ObjectKey> objectKeys = objectKeyPaths.stream()
            .map(objectKeyCreator::from)
            .collect(Collectors.toSet());
        // Delete files from the storage backend. Deletion may be partial (e.g. under S3 throttling):
        // only the keys the backend confirmed deleted are dereferenced in the control plane, so the
        // remaining keys stay marked for deletion and are retried on the next cycle instead of being
        // re-attempted after already being deleted.
        final Set<ObjectKey> deletedKeys = storage.delete(objectKeys);
        metrics.recordFileCleanerFilesFailed(objectKeyPaths.size() - deletedKeys.size());
        if (deletedKeys.isEmpty()) {
            LOGGER.warn("No files deleted from storage out of {} candidates; retrying next cycle",
                objectKeyPaths.size());
            return 0;
        }
        final Set<String> deletedPaths = deletedKeys.stream()
            .map(ObjectKey::value)
            .collect(Collectors.toSet());
        // update control plane
        final DeleteFilesRequest request = new DeleteFilesRequest(deletedPaths);
        controlPlane.deleteFiles(request);

        metrics.recordFileCleanerCompleted(deletedPaths.size());
        return deletedPaths.size();
    }

    @Override
    public void close() throws IOException {
        // SharedState owns the storage backend lifecycle; only close component metrics here.
        metrics.close();
    }
}
