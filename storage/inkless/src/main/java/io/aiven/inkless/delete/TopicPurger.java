/*
 * Inkless
 * Copyright (C) 2026 Aiven OY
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
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.aiven.inkless.TimeUtils;
import io.aiven.inkless.common.SharedState;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.PurgeDeletedLogsResponse;

public class TopicPurger implements Runnable, Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TopicPurger.class);

    public static final String CAP_REACHED_LOG_FRAGMENT = "per-cycle cap reached";

    final Time time;
    final ControlPlane controlPlane;
    final int maxBatchesPerCycle;
    final Duration interval;
    final TopicPurgerMetrics metrics;
    private final BooleanSupplier isDesignatedRunner;
    private final ExponentialBackoff errorBackoff = new ExponentialBackoff(100, 2, 60 * 1000, 0.2);
    private final AtomicInteger attempts = new AtomicInteger();
    // A sleep in `run()` holds a thread of the shared `KafkaScheduler`. Use a timestamp gate for
    // steady-state pacing, error backoff, and next-tick continuation while deleted work remains.
    private volatile long nextEligibleMs;
    private boolean wasActive;

    public TopicPurger(SharedState sharedState) {
        this(
            sharedState.time(),
            sharedState.controlPlane(),
            sharedState.config().topicPurgerMaxBatchesPerCycle(),
            sharedState.config().topicPurgerInterval(),
            () -> sharedState.metadata().isClusterMaintenanceBroker(sharedState.brokerId())
        );
    }

    // package-private constructor for testing
    TopicPurger(Time time,
                ControlPlane controlPlane,
                int maxBatchesPerCycle,
                Duration interval,
                BooleanSupplier isDesignatedRunner) {
        this.time = time;
        this.controlPlane = controlPlane;
        this.maxBatchesPerCycle = maxBatchesPerCycle;
        this.interval = Objects.requireNonNull(interval, "interval cannot be null");
        this.isDesignatedRunner = Objects.requireNonNull(isDesignatedRunner, "isDesignatedRunner cannot be null");
        this.metrics = new TopicPurgerMetrics(time, this.isDesignatedRunner);
    }

    @Override
    public void run() {
        // Gate before pacing and backoff so a demoted broker clears stale state immediately
        // instead of holding frozen values across leadership changes.
        if (!isDesignatedRunner.getAsBoolean()) {
            if (wasActive) {
                LOGGER.info("Yielded cluster maintenance role for topic purging");
                wasActive = false;
            }
            attempts.set(0);
            nextEligibleMs = 0;
            metrics.recordTopicPurgerStandby();
            return;
        }
        if (!wasActive) {
            LOGGER.info("Assumed cluster maintenance role for topic purging");
            wasActive = true;
        }
        if (time.milliseconds() < nextEligibleMs) {
            return;
        }
        try {
            metrics.recordTopicPurgerStart();
            final PurgeDeletedLogsResponse result = TimeUtils.measureDurationMs(time,
                () -> controlPlane.purgeDeletedLogs(maxBatchesPerCycle),
                metrics::recordTopicPurgerTotalTime);

            metrics.recordTopicPurgerWorkRemain(result.moreRemain());
            if (result.isEmpty()) {
                LOGGER.debug("No purge work this cycle");
            } else {
                final boolean saturated = result.capReached();
                if (saturated) {
                    metrics.recordTopicPurgerCycleSaturated();
                    LOGGER.info("Running topic purger: deleted {} batches, purged {} logs, marked {} files "
                            + "({}, more remain)",
                        result.batchesDeleted(), result.logsPurged(), result.filesMarked(),
                        CAP_REACHED_LOG_FRAGMENT);
                } else {
                    LOGGER.info("Running topic purger: deleted {} batches, purged {} logs, marked {} files",
                        result.batchesDeleted(), result.logsPurged(), result.filesMarked());
                }
                metrics.recordTopicPurgerCompleted(result.batchesDeleted(), result.logsPurged(), result.filesMarked());
            }

            attempts.set(0);
            metrics.recordTopicPurgerCycleSucceeded();
            // Continue draining on the next scheduler tick when work remains and this cycle made
            // progress. If `isEmpty()` is true, wait the full interval to avoid spinning.
            nextEligibleMs = (result.moreRemain() && !result.isEmpty()) ? 0 : time.milliseconds() + interval.toMillis();
        } catch (final ControlPlaneUnavailableException e) {
            // Let the caller (ReplicaManager.runIfControlPlaneAvailable) catch this and skip quietly.
            // Arming the error backoff here would also delay the first tick after the control plane
            // comes back, since a gated tick is not a failure to retreat from.
            throw e;
        } catch (final Exception e) {
            metrics.recordTopicPurgerError();
            final long backoff = errorBackoff.backoff(attempts.incrementAndGet());
            nextEligibleMs = time.milliseconds() + backoff;
            LOGGER.error("Error while purging deleted logs, skipping ticks for the next {}", Duration.ofMillis(backoff), e);
        }
    }

    @Override
    public void close() throws IOException {
        metrics.close();
    }
}
