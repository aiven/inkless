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

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.aiven.inkless.cache.CrossTierLogStartCache;
import io.aiven.inkless.control_plane.AdvanceCrossTierLogStartOffsetRequest;
import io.aiven.inkless.control_plane.AdvanceCrossTierLogStartOffsetResponse;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.MetadataView;

/**
 * Reports the cross-tier (remote) log start offset of consolidating diskless partitions to the
 * control plane.
 *
 * <p>For a born-consolidated topic, only the partition's classic leader observes remote retention
 * advancing the lowest readable offset (via its {@code RemoteLogManager}). Followers fetch from the
 * diskless WAL and never learn this value, so a {@code ListOffsets(EARLIEST)} served by a follower
 * would return a stale offset. This reporter persists the leader's observation in the control plane
 * so that any broker can serve the correct value (see {@code advanceCrossTierLogStartOffset}).
 *
 * <p>The {@code RemoteLogManager} callback reports synchronously through {@link #report}, before
 * the {@code RemoteLogManager} deletes the expired remote segments. The reporter skips values that
 * don't strictly advance, since remote retention is monotonic and the control plane stores the
 * value forward-only.
 *
 * <p>Production code doesn't call the buffered {@link #enqueue} path, which {@link #run()} flushes
 * periodically and {@link #close()} flushes on shutdown.
 */
public class CrossTierLogStartReporter implements Runnable, Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(CrossTierLogStartReporter.class);

    // Bounds for the lastReported dedup cache. It is a soft optimization, not a source of truth:
    // the control plane is forward-only and idempotent, so an evicted entry only costs a single
    // redundant (no-op) advance call. Bounding it keeps a long-lived broker that leads many
    // partitions over time (incl. deleted/recreated topics, which get fresh topic ids) from leaking.
    static final long LAST_REPORTED_MAX_SIZE = 10_000;
    static final Duration LAST_REPORTED_EXPIRE_AFTER_ACCESS = Duration.ofHours(1);

    private final MetadataView metadataView;
    private final ControlPlane controlPlane;
    private final CrossTierLogStartCache crossTierLogStartCache;
    private final CrossTierLogStartReporterMetrics metrics;
    private volatile boolean periodicFlushStopped = false;

    // Pending updates not yet flushed to the control plane (per partition, highest reported offset).
    private final ConcurrentHashMap<TopicIdPartition, Long> pending = new ConcurrentHashMap<>();
    // Highest offset already accepted by the control plane, used to drop non-advancing reports.
    // Bounded/expiring (see above) so it can't grow without bound as leadership churns.
    private final Cache<TopicIdPartition, Long> lastReported = Caffeine.newBuilder()
        .maximumSize(LAST_REPORTED_MAX_SIZE)
        .expireAfterAccess(LAST_REPORTED_EXPIRE_AFTER_ACCESS)
        .build();

    public CrossTierLogStartReporter(final MetadataView metadataView,
                                     final ControlPlane controlPlane,
                                     final CrossTierLogStartCache crossTierLogStartCache) {
        this.metadataView = Objects.requireNonNull(metadataView, "metadataView cannot be null");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane cannot be null");
        this.crossTierLogStartCache = Objects.requireNonNull(crossTierLogStartCache, "crossTierLogStartCache cannot be null");
        this.metrics = new CrossTierLogStartReporterMetrics(pending::size);
    }

    /**
     * Buffers a cross-tier log start offset observed on this broker (the partition's classic leader).
     *
     * <p>No-op unless the topic is a consolidating diskless topic and the value strictly advances the
     * last reported offset. The next {@link #run()} or {@link #close()} flushes the buffered value. A
     * caller that deletes data based on the value must use {@link #report} instead.
     */
    public void enqueue(final TopicPartition topicPartition, final long remoteLogStartOffset) {
        final TopicIdPartition tidp = reportable(topicPartition, remoteLogStartOffset);
        if (tidp == null) {
            return;
        }
        pending.merge(tidp, remoteLogStartOffset, Math::max);
        if (periodicFlushStopped) {
            flushQuietly();
        }
    }

    /**
     * Reports a cross-tier log start offset to the control plane and returns after the control
     * plane stores it.
     *
     * <p>Call this before an irreversible step, such as deleting remote segments, so that a crash or
     * a control-plane outage can't lose the report. Skips the values that {@link #enqueue} skips.
     *
     * @throws CrossTierLogStartReportException if the control plane call fails or rejects the report.
     *         The caller must not take the irreversible step and can retry later.
     */
    public void report(final TopicPartition topicPartition, final long remoteLogStartOffset) {
        final TopicIdPartition tidp = reportable(topicPartition, remoteLogStartOffset);
        if (tidp == null) {
            return;
        }
        final AdvanceCrossTierLogStartOffsetResponse response;
        try {
            response = controlPlane.advanceCrossTierLogStartOffset(
                List.of(new AdvanceCrossTierLogStartOffsetRequest(tidp.topicId(), tidp.partition(), remoteLogStartOffset))
            ).get(0);
        } catch (final Exception e) {
            metrics.recordReportError();
            // The caller already sees an unavailable control plane as a retriable exception, so only other failures warn.
            if (!(e instanceof ControlPlaneUnavailableException)) {
                LOGGER.warn("Failed to report cross-tier log start offset {} for {}", remoteLogStartOffset, tidp, e);
            }
            throw new CrossTierLogStartReportException(
                "Failed to report cross-tier log start offset " + remoteLogStartOffset + " for " + tidp, e);
        }
        if (response.errors() != Errors.NONE) {
            if (response.errors() == Errors.UNKNOWN_TOPIC_OR_PARTITION) {
                lastReported.invalidate(tidp);
                LOGGER.debug("Cross-tier log start offset report for {} returned unknown topic or partition", tidp);
            } else {
                LOGGER.warn("Cross-tier log start offset report for {} returned error: {}", tidp, response.errors());
                metrics.recordReportError();
            }
            throw new CrossTierLogStartReportException(
                "Cross-tier log start offset report for " + tidp + " returned error: " + response.errors(), null);
        }
        recordAccepted(tidp, response.remoteLogStartOffset());
    }

    /**
     * Returns the partition to report for, or null to skip the report. The method skips an unknown
     * value, a topic that isn't consolidating, an unresolved topic id, and a value that doesn't
     * advance the last reported offset.
     */
    private TopicIdPartition reportable(final TopicPartition topicPartition, final long remoteLogStartOffset) {
        // A negative value means the earliest is unknown. 0 is a valid cross-tier earliest, so it passes through.
        // The control plane never stores a first value below the log start, so a report of 0 can't move EARLIEST
        // below it.
        if (remoteLogStartOffset < 0) {
            return null;
        }
        final String topic = topicPartition.topic();
        if (!metadataView.isConsolidatingDisklessTopic(topic)) {
            return null;
        }
        final Uuid topicId = metadataView.getTopicId(topic);
        if (topicId == null || topicId.equals(Uuid.ZERO_UUID)) {
            return null;
        }
        final TopicIdPartition tidp = new TopicIdPartition(topicId, topicPartition.partition(), topic);
        final Long last = lastReported.getIfPresent(tidp);
        if (last != null && remoteLogStartOffset <= last) {
            return null;
        }
        return tidp;
    }

    private void recordAccepted(final TopicIdPartition tidp, final long stored) {
        lastReported.asMap().merge(tidp, stored, Math::max);
        // Write-through: keep the leader's local read path from re-querying the control plane.
        crossTierLogStartCache.put(tidp, stored);
        metrics.recordPartitionReported();
        LOGGER.trace("Reported cross-tier log start offset for {}: stored={}", tidp, stored);
    }

    /**
     * Signals that the control plane didn't store a synchronous report. It extends
     * {@link RetriableException} so the {@code RemoteLogManager} task logs it at debug and retries on
     * its next run.
     */
    public static class CrossTierLogStartReportException extends RetriableException {
        public CrossTierLogStartReportException(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    @Override
    public void run() {
        try {
            flush();
        } catch (final ControlPlaneUnavailableException e) {
            // Let the caller (ReplicaManager.runIfControlPlaneAvailable) catch this and skip
            // quietly.
            throw e;
        } catch (final Exception e) {
            LOGGER.error("Error reporting cross-tier log start offsets", e);
        }
    }

    private void flush() {
        if (pending.isEmpty()) {
            return;
        }

        // Atomically drain the currently pending updates; concurrent enqueues will be picked up next flush.
        final List<TopicIdPartition> partitions = new ArrayList<>();
        final List<AdvanceCrossTierLogStartOffsetRequest> requests = new ArrayList<>();
        for (final TopicIdPartition tidp : List.copyOf(pending.keySet())) {
            final Long offset = pending.remove(tidp);
            if (offset == null) {
                continue;
            }
            final Long last = lastReported.getIfPresent(tidp);
            if (last != null && offset <= last) {
                continue;
            }
            partitions.add(tidp);
            requests.add(new AdvanceCrossTierLogStartOffsetRequest(tidp.topicId(), tidp.partition(), offset));
        }

        if (requests.isEmpty()) {
            return;
        }

        final List<AdvanceCrossTierLogStartOffsetResponse> responses;
        try {
            responses = controlPlane.advanceCrossTierLogStartOffset(requests);
        } catch (final Exception e) {
            // Re-buffer so the next flush retries; control-plane storage is forward-only, so retries are safe.
            for (int i = 0; i < requests.size(); i++) {
                pending.merge(partitions.get(i), requests.get(i).remoteLogStartOffset(), Math::max);
            }
            metrics.recordReportError();
            throw e;
        }

        for (int i = 0; i < responses.size(); i++) {
            final TopicIdPartition tidp = partitions.get(i);
            final AdvanceCrossTierLogStartOffsetResponse response = responses.get(i);
            switch (response.errors()) {
                case NONE -> recordAccepted(tidp, response.remoteLogStartOffset());
                case UNKNOWN_TOPIC_OR_PARTITION -> {
                    // Topic/partition gone (e.g. deleted); stop tracking it.
                    lastReported.invalidate(tidp);
                    LOGGER.debug("Cross-tier log start offset report for {} returned unknown topic or partition", tidp);
                }
                default -> {
                    pending.merge(tidp, requests.get(i).remoteLogStartOffset(), Math::max);
                    metrics.recordReportError();
                    LOGGER.error("Cross-tier log start offset report for {} returned error: {}", tidp, response.errors());
                }
            }
        }
    }

    // Visible for testing.
    Map<TopicIdPartition, Long> pendingView() {
        return Map.copyOf(pending);
    }

    @Override
    public void close() {
        periodicFlushStopped = true;
        flushQuietly();
        metrics.close();
    }

    private void flushQuietly() {
        try {
            flush();
        } catch (final Exception e) {
            LOGGER.error("Error reporting cross-tier log start offsets", e);
        }
    }
}
