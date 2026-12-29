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
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.MockTime;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.aiven.inkless.control_plane.ControlPlane;
import io.aiven.inkless.control_plane.ControlPlaneException;
import io.aiven.inkless.control_plane.ListOffsetsResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CrossTierLogStartResolverTest {

    private static final TopicIdPartition TIDP = new TopicIdPartition(Uuid.randomUuid(), 0, "topic");

    private final ControlPlane controlPlane = mock(ControlPlane.class);
    private final CrossTierLogStartCache cache = new CaffeineCrossTierLogStartCache(Duration.ofMinutes(1));
    private final MockTime time = new MockTime();

    @AfterEach
    void closeCache() throws IOException {
        cache.close();
    }

    private CrossTierLogStartResolver newResolver() {
        return new CrossTierLogStartResolver(controlPlane, cache, CrossTierLogStartResolver.newExecutor(), time::nanoseconds);
    }

    // The control plane answers after the test counts the returned latch down.
    private CountDownLatch answerWhenReleased(final long offset) {
        final CountDownLatch release = new CountDownLatch(1);
        when(controlPlane.listOffsets(anyList())).thenAnswer(invocation -> {
            release.await();
            return List.of(ListOffsetsResponse.success(TIDP, 0L, offset));
        });
        return release;
    }

    @Test
    void resolveWithoutBlockingReturnsUnknownThenFillsTheCacheInTheBackground() {
        final CountDownLatch release = answerWhenReleased(42L);
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            assertThat(resolver.resolveWithoutBlocking(TIDP)).isEmpty();
            release.countDown();
            await().untilAsserted(() -> assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(42L));
        }
    }

    @Test
    void resolveQueriesTheControlPlaneOnAMissAndCachesTheAnswer() {
        when(controlPlane.listOffsets(anyList()))
            .thenReturn(List.of(ListOffsetsResponse.success(TIDP, 0L, 42L)));
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            assertThat(resolver.resolve(TIDP)).hasValue(42L);
            assertThat(cache.get(TIDP)).isEqualTo(42L);
        }
    }

    @Test
    void blockedLookupsDontBlockCallersAndTheWorkIsBounded() throws Exception {
        final int accepted = CrossTierLogStartResolver.THREADS + CrossTierLogStartResolver.QUEUE_CAPACITY;
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch lookups = new CountDownLatch(accepted);
        when(controlPlane.listOffsets(anyList())).thenAnswer(invocation -> {
            lookups.countDown();
            release.await();
            return List.of(ListOffsetsResponse.unknownServerError(TIDP));
        });
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            for (int i = 0; i < accepted + 50; i++) {
                resolver.resolveWithoutBlocking(new TopicIdPartition(Uuid.randomUuid(), i, "topic"));
            }
            release.countDown();
            assertThat(lookups.await(30, TimeUnit.SECONDS)).isTrue();
            verify(controlPlane, times(accepted)).listOffsets(anyList());

            // Once the queue has drained, it takes a new miss again.
            final TopicIdPartition late = new TopicIdPartition(Uuid.randomUuid(), 0, "late");
            await().untilAsserted(() -> {
                resolver.resolveWithoutBlocking(late);
                verify(controlPlane, times(accepted + 1)).listOffsets(anyList());
            });
        }
    }

    @Test
    void queuesOneLookupPerPartitionInFlight() throws Exception {
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch entered = new CountDownLatch(1);
        when(controlPlane.listOffsets(anyList())).thenAnswer(invocation -> {
            entered.countDown();
            release.await();
            return List.of(ListOffsetsResponse.success(TIDP, 0L, 7L));
        });
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            for (int i = 0; i < 10; i++) {
                resolver.resolveWithoutBlocking(TIDP);
            }
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
            release.countDown();
            await().untilAsserted(() -> assertThat(cache.get(TIDP)).isEqualTo(7L));
            verify(controlPlane, times(1)).listOffsets(anyList());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedLookupLeavesTheCacheEmptyAndRetriesOnlyAfterTheCooldown(final boolean throwsException) {
        if (throwsException) {
            when(controlPlane.listOffsets(anyList())).thenThrow(new ControlPlaneException("boom"));
        } else {
            when(controlPlane.listOffsets(anyList()))
                .thenReturn(List.of(ListOffsetsResponse.unknownServerError(TIDP)));
        }
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            resolver.resolveWithoutBlocking(TIDP);
            // Wait until the worker records the cooldown and clears in-flight.
            await().until(() -> !resolver.isInFlight(TIDP));
            verify(controlPlane, times(1)).listOffsets(anyList());

            time.sleep(CrossTierLogStartResolver.FAILURE_COOLDOWN.toMillis() - 1);
            resolver.resolveWithoutBlocking(TIDP);
            assertThat(resolver.isInFlight(TIDP)).isFalse();
            verify(controlPlane, times(1)).listOffsets(anyList());
            assertThat(cache.get(TIDP)).isNull();

            time.sleep(2);
            resolver.resolveWithoutBlocking(TIDP);
            await().untilAsserted(() -> verify(controlPlane, times(2)).listOffsets(anyList()));
        }
    }

    @Test
    void lastKnownOffsetSurvivesCacheExpiryWhileTheControlPlaneIsDown() throws IOException {
        when(controlPlane.listOffsets(anyList())).thenThrow(new ControlPlaneException("boom"));
        try (final CaffeineCrossTierLogStartCache shortLived =
                 new CaffeineCrossTierLogStartCache(Duration.ofSeconds(10), time::nanoseconds);
             final CrossTierLogStartResolver resolver =
                 new CrossTierLogStartResolver(
                     controlPlane, shortLived, CrossTierLogStartResolver.newExecutor(), time::nanoseconds)) {
            shortLived.put(TIDP, 42L);
            assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(42L);

            time.sleep(Duration.ofSeconds(11).toMillis());

            assertThat(shortLived.get(TIDP)).isNull();
            assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(42L);
            // Another partition has no known offset, so it stays unknown.
            assertThat(resolver.resolveWithoutBlocking(new TopicIdPartition(Uuid.randomUuid(), 0, "topic"))).isEmpty();
        }
    }

    @Test
    void recoversAfterTheCooldownWhenTheControlPlaneReturns() {
        when(controlPlane.listOffsets(anyList()))
            .thenThrow(new ControlPlaneException("boom"))
            .thenReturn(List.of(ListOffsetsResponse.success(TIDP, 0L, 42L)));
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            assertThat(resolver.resolveWithoutBlocking(TIDP)).isEmpty();
            await().until(() -> !resolver.isInFlight(TIDP));

            time.sleep(CrossTierLogStartResolver.FAILURE_COOLDOWN.toMillis() + 1);
            resolver.resolveWithoutBlocking(TIDP);

            await().untilAsserted(() -> assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(42L));
            assertThat(cache.get(TIDP)).isEqualTo(42L);
        }
    }

    @Test
    void aLateLowerCacheWriteDoesNotLowerTheAnswer() throws IOException {
        try (final CaffeineCrossTierLogStartCache shortLived =
                 new CaffeineCrossTierLogStartCache(Duration.ofSeconds(10), time::nanoseconds);
             final CrossTierLogStartResolver resolver =
                 new CrossTierLogStartResolver(
                     controlPlane, shortLived, CrossTierLogStartResolver.newExecutor(), time::nanoseconds)) {
            shortLived.put(TIDP, 100L);
            assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(100L);

            time.sleep(Duration.ofSeconds(11).toMillis());
            shortLived.put(TIDP, 30L);

            assertThat(shortLived.get(TIDP)).isEqualTo(30L);
            assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(100L);
        }
    }

    @Test
    void disabledCacheStillGuardsFromTheLastKnownOffset() {
        final CountDownLatch release = answerWhenReleased(42L);
        try (final CrossTierLogStartResolver resolver =
                 new CrossTierLogStartResolver(controlPlane, new NullCrossTierLogStartCache())) {
            assertThat(resolver.resolveWithoutBlocking(TIDP)).isEmpty();
            release.countDown();
            await().untilAsserted(() -> assertThat(resolver.resolveWithoutBlocking(TIDP)).hasValue(42L));
        }
    }

    @Test
    void failedExecuteDoesNotLeaveThePartitionInFlight() {
        final ThreadPoolExecutor failing = new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1)) {
            @Override
            public void execute(final Runnable command) {
                throw new OutOfMemoryError("unable to create native thread");
            }
        };
        try (final CrossTierLogStartResolver resolver =
                 new CrossTierLogStartResolver(controlPlane, cache, failing, time::nanoseconds)) {
            assertThatThrownBy(() -> resolver.resolveWithoutBlocking(TIDP)).isInstanceOf(OutOfMemoryError.class);
            assertThat(resolver.isInFlight(TIDP)).isFalse();
        }
    }

    @Test
    void closeInterruptsABlockedLookupAndRejectsNewWork() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final AtomicBoolean interrupted = new AtomicBoolean();
        when(controlPlane.listOffsets(anyList())).thenAnswer(invocation -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (final InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
            return List.of();
        });
        try (final CrossTierLogStartResolver resolver = newResolver()) {
            resolver.resolveWithoutBlocking(TIDP);
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();

            resolver.close();

            await().untilTrue(interrupted);
            resolver.resolveWithoutBlocking(new TopicIdPartition(Uuid.randomUuid(), 1, "topic"));
            verify(controlPlane, times(1)).listOffsets(anyList());
        }
    }
}
