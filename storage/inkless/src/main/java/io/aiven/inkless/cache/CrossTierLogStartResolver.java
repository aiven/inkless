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
package io.aiven.inkless.cache;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.protocol.Errors;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import io.aiven.inkless.common.InklessThreadFactory;
import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ListOffsetsRequest;
import io.aiven.inkless.control_plane.ListOffsetsResponse;

/**
 * Resolves the cross-tier earliest offset of a partition through the {@link CrossTierLogStartCache}.
 *
 * <p>A request handler uses {@link #resolveWithoutBlocking} so an unreachable coordinator can't block it.
 * Only a best-effort check may rely on the result. Deleting data requires a direct read of the control plane.
 */
public class CrossTierLogStartResolver implements Closeable {

    private static final Logger LOGGER = LoggerFactory.getLogger(CrossTierLogStartResolver.class);

    static final int THREADS = 2;
    static final int QUEUE_CAPACITY = 256;
    static final Duration FAILURE_COOLDOWN = Duration.ofSeconds(5);
    private static final long MAX_RECENT_FAILURES = 4096;
    private static final long MAX_KNOWN_PARTITIONS = 10_000;
    private static final Duration KNOWN_IDLE_EXPIRY = Duration.ofHours(1);

    private final ControlPlane controlPlane;
    private final CrossTierLogStartCache cache;
    private final ExecutorService executor;
    // The earliest offset only moves forward, so the last one seen stays a safe lower bound after its cache
    // entry expires, or when the cache is off.
    private final Cache<TopicIdPartition, Long> lastKnownEarliest;
    private final Set<TopicIdPartition> inFlight = ConcurrentHashMap.newKeySet();
    private final Cache<TopicIdPartition, Boolean> recentFailures;

    public CrossTierLogStartResolver(final ControlPlane controlPlane, final CrossTierLogStartCache cache) {
        this(controlPlane, cache, newExecutor(), Ticker.systemTicker());
    }

    // Visible for testing.
    CrossTierLogStartResolver(final ControlPlane controlPlane,
                              final CrossTierLogStartCache cache,
                              final ExecutorService executor,
                              final Ticker ticker) {
        this.controlPlane = controlPlane;
        this.cache = cache;
        this.executor = executor;
        this.recentFailures = Caffeine.newBuilder()
            .expireAfterWrite(FAILURE_COOLDOWN)
            .maximumSize(MAX_RECENT_FAILURES)
            .ticker(ticker)
            .build();
        this.lastKnownEarliest = Caffeine.newBuilder()
            .expireAfterAccess(KNOWN_IDLE_EXPIRY)
            .maximumSize(MAX_KNOWN_PARTITIONS)
            .ticker(ticker)
            .build();
    }

    /**
     * Returns the earliest offset from the cache, or from the control plane on a miss, waiting for it on
     * the calling thread. Empty if the offset is unknown.
     */
    public OptionalLong resolve(final TopicIdPartition topicIdPartition) {
        final Long cached = cache.get(topicIdPartition);
        if (cached != null) {
            return OptionalLong.of(cached);
        }
        try {
            return queryAndCache(topicIdPartition);
        } catch (final Exception e) {
            LOGGER.warn("Failed to resolve the cross-tier earliest offset for {} from the control plane",
                topicIdPartition, e);
            return OptionalLong.empty();
        }
    }

    /**
     * Returns the earliest offset from the cache, never below the last known one. On a miss, queues a
     * background refresh and returns the last known offset at once, or empty if there is none.
     */
    public OptionalLong resolveWithoutBlocking(final TopicIdPartition topicIdPartition) {
        final Long cached = cache.get(topicIdPartition);
        if (cached != null) {
            return OptionalLong.of(lastKnownEarliest.asMap().merge(topicIdPartition, cached, Math::max));
        }
        refreshAsync(topicIdPartition);
        final Long known = lastKnownEarliest.getIfPresent(topicIdPartition);
        return known == null ? OptionalLong.empty() : OptionalLong.of(known);
    }

    // Visible for testing.
    static ThreadPoolExecutor newExecutor() {
        return new ThreadPoolExecutor(
            THREADS,
            THREADS,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(QUEUE_CAPACITY),
            new InklessThreadFactory("inkless-cross-tier-log-start-", true),
            new ThreadPoolExecutor.AbortPolicy()
        );
    }

    private void refreshAsync(final TopicIdPartition topicIdPartition) {
        if (recentFailures.getIfPresent(topicIdPartition) != null || !inFlight.add(topicIdPartition)) {
            return;
        }
        // A worker can record a failure between the cooldown check and the add.
        if (recentFailures.getIfPresent(topicIdPartition) != null) {
            inFlight.remove(topicIdPartition);
            return;
        }
        boolean queued = false;
        try {
            executor.execute(() -> refresh(topicIdPartition));
            queued = true;
        } catch (final RejectedExecutionException e) {
            // Queue full or closed. A later miss retries.
        } finally {
            if (!queued) {
                inFlight.remove(topicIdPartition);
            }
        }
    }

    // Visible for testing.
    boolean isInFlight(final TopicIdPartition topicIdPartition) {
        return inFlight.contains(topicIdPartition);
    }

    private void refresh(final TopicIdPartition topicIdPartition) {
        try {
            if (queryAndCache(topicIdPartition).isEmpty()) {
                recentFailures.put(topicIdPartition, Boolean.TRUE);
            }
        } catch (final Exception e) {
            if (executor.isShutdown()) {
                // close() interrupted the lookup, so skip the cooldown and the log.
                return;
            }
            recentFailures.put(topicIdPartition, Boolean.TRUE);
            LOGGER.warn("Failed to refresh the cross-tier earliest offset for {} from the control plane",
                topicIdPartition, e);
        } finally {
            inFlight.remove(topicIdPartition);
        }
    }

    private OptionalLong queryAndCache(final TopicIdPartition topicIdPartition) {
        final List<ListOffsetsResponse> responses = controlPlane.listOffsets(
            List.of(new ListOffsetsRequest(topicIdPartition, ListOffsetsRequest.EARLIEST_TIMESTAMP)));
        if (responses != null && !responses.isEmpty()
            && responses.get(0).errors() == Errors.NONE && responses.get(0).offset() >= 0) {
            final long offset = responses.get(0).offset();
            cache.put(topicIdPartition, offset);
            lastKnownEarliest.asMap().merge(topicIdPartition, offset, Math::max);
            return OptionalLong.of(offset);
        }
        return OptionalLong.empty();
    }

    /** Stops the refresh workers and drops queued lookups. */
    @Override
    public void close() {
        executor.shutdownNow();
        inFlight.clear();
        recentFailures.invalidateAll();
        lastKnownEarliest.invalidateAll();
    }
}
