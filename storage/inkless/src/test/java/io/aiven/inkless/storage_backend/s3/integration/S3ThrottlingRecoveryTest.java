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
package io.aiven.inkless.storage_backend.s3.integration;

import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Metrics;

import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.aiven.inkless.common.ByteRange;
import io.aiven.inkless.storage_backend.common.StorageBackendTimeoutException;
import io.aiven.inkless.storage_backend.common.fixtures.TestObjectKey;
import io.aiven.inkless.storage_backend.s3.S3Storage;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.regions.Region;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.findAll;
import static com.github.tomakehurst.wiremock.client.WireMock.resetAllRequests;
import static com.github.tomakehurst.wiremock.client.WireMock.stubFor;
import static com.github.tomakehurst.wiremock.common.ContentTypes.CONTENT_TYPE;
import static org.apache.hc.core5.http.ContentType.APPLICATION_XML;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.DOUBLE;

@Tag("integration")
@WireMockTest
class S3ThrottlingRecoveryTest {
    private static final String BUCKET_NAME = "test-bucket";
    private static final String S3_CLIENT_METRICS = "s3-client-metrics";
    private static final String SLOW_DOWN_BODY =
        "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>";

    private final Metrics metrics = new Metrics();
    private final S3Storage storage = new S3Storage(metrics);

    @AfterEach
    void tearDown() throws Exception {
        storage.close();
        metrics.close();
    }

    /**
     * Regression test for KC-874: after a throttling response arms the SDK rate limiter and
     * concurrent reads arrive faster than its fill rate, reads must recover once S3 stops
     * throttling rather than staying locked in call timeouts until restart.
     */
    @Test
    void recoversAfterThrottlingUnderConcurrentLoad(final WireMockRuntimeInfo wmRuntimeInfo) throws Exception {
        final Map<String, Object> configs = Map.of(
            "s3.bucket.name", BUCKET_NAME,
            "s3.region", Region.US_EAST_1.id(),
            "s3.endpoint.url", wmRuntimeInfo.getHttpBaseUrl(),
            "s3.path.style.access.enabled", "true",
            "s3.api.call.timeout", 500,
            "s3.api.call.attempt.timeout", 250,
            "aws.credentials.provider.class", AnonymousCredentialsProvider.class.getName()
        );
        storage.configure(configs);

        // Phase 1: trigger S3 throttling (503 SlowDown).
        stubFor(any(anyUrl())
            .willReturn(aResponse()
                .withStatus(HttpStatusCode.SERVICE_UNAVAILABLE)
                .withHeader(CONTENT_TYPE, APPLICATION_XML.getMimeType())
                .withBody(SLOW_DOWN_BODY)));

        try {
            storage.fetch(new TestObjectKey("key"), new ByteRange(0, 4));
        } catch (final Exception ignored) {
            // Expected to fail after throttling retries or call timeout.
        }

        assertThat(getMetric("throttling-errors-total").metricValue())
            .asInstanceOf(DOUBLE)
            .isGreaterThanOrEqualTo(1.0);

        // Phase 2 - S3 stops throttling and returns 200 OK immediately.
        stubFor(any(anyUrl())
            .willReturn(aResponse()
                .withStatus(HttpStatusCode.OK)
                .withBody("hello")));

        // Drive concurrent fetches across 16 workers for 3 seconds. With `ADAPTIVE_V2`, the
        // armed rate limiter's token debt pushes waits past the 500 ms call timeout and keeps
        // every subsequent call timing out. With `STANDARD`, calls succeed immediately.
        final int workers = 16;
        final ExecutorService executor = Executors.newFixedThreadPool(workers);
        final AtomicBoolean running = new AtomicBoolean(true);
        final AtomicBoolean measurementPhase = new AtomicBoolean(false);
        final AtomicInteger successesDuringMeasurement = new AtomicInteger();
        final AtomicInteger failuresDuringMeasurement = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(workers);

        final List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < workers; i++) {
            futures.add(executor.submit(() -> {
                started.countDown();
                while (running.get()) {
                    try (var ignored = storage.fetch(new TestObjectKey("key"), new ByteRange(0, 4))) {
                        if (measurementPhase.get()) {
                            successesDuringMeasurement.incrementAndGet();
                        }
                    } catch (final Exception e) {
                        if (measurementPhase.get()) {
                            failuresDuringMeasurement.incrementAndGet();
                        }
                    }
                }
            }));
        }

        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            // Let initial burst settle for 1.5 s, then measure steady-state recovery over 1.5 s.
            Thread.sleep(1_500);
            measurementPhase.set(true);
            Thread.sleep(1_500);
            running.set(false);
            for (final Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
        } finally {
            running.set(false);
            executor.shutdownNow();
        }

        assertThat(successesDuringMeasurement.get())
            .as("fetches must recover after S3 stops throttling (failures=%d, configuredTimeouts=%s)",
                failuresDuringMeasurement.get(),
                getMetric("configured-timeout-errors-total").metricValue())
            .isGreaterThan(0);
        assertThat(failuresDuringMeasurement.get())
            .as("steady-state fetches should not fail once S3 is healthy")
            .isZero();
    }

    /**
     * Verifies that when the client uses `adaptive_v2` and calls time out inside the pre-attempt
     * rate-limiter sleep without an `ApiCallAttempt` child, `configured-timeout-errors` still
     * records every `ApiCallTimeoutException` globally and per operation.
     */
    @Test
    void adaptiveV2PreAttemptTimeoutsAreRecordedInMetrics(final WireMockRuntimeInfo wmRuntimeInfo) throws Exception {
        final Map<String, Object> configs = Map.of(
            "s3.bucket.name", BUCKET_NAME,
            "s3.region", Region.US_EAST_1.id(),
            "s3.endpoint.url", wmRuntimeInfo.getHttpBaseUrl(),
            "s3.path.style.access.enabled", "true",
            "s3.api.call.timeout", 500,
            "s3.api.call.attempt.timeout", 250,
            "s3.retry.mode", "adaptive_v2",
            "aws.credentials.provider.class", AnonymousCredentialsProvider.class.getName()
        );
        storage.configure(configs);

        stubFor(any(anyUrl())
            .willReturn(aResponse()
                .withStatus(HttpStatusCode.SERVICE_UNAVAILABLE)
                .withHeader(CONTENT_TYPE, APPLICATION_XML.getMimeType())
                .withBody(SLOW_DOWN_BODY)));

        try {
            storage.fetch(new TestObjectKey("key"), new ByteRange(0, 4));
        } catch (final Exception ignored) {
            // Expected to arm the adaptive rate limiter.
        }

        stubFor(any(anyUrl())
            .willReturn(aResponse()
                .withStatus(HttpStatusCode.OK)
                .withBody("hello")));

        final Map<String, String> getObjectTags = Map.of("operation", "GetObject");
        final double baselineGlobal = (double) getMetric("configured-timeout-errors-total").metricValue();
        final double baselineGetObject = metricValueOrZero("configured-timeout-errors-total", getObjectTags);
        resetAllRequests();

        final int workers = 8;
        final ExecutorService executor = Executors.newFixedThreadPool(workers);
        final AtomicBoolean running = new AtomicBoolean(true);
        final AtomicInteger concurrentCallTimeouts = new AtomicInteger();
        final List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < workers; i++) {
            futures.add(executor.submit(() -> {
                while (running.get()) {
                    try (var ignored = storage.fetch(new TestObjectKey("key"), new ByteRange(0, 4))) {
                        // Drive token debt past apiCallTimeout.
                    } catch (final StorageBackendTimeoutException e) {
                        if (e.getCause() instanceof ApiCallTimeoutException) {
                            concurrentCallTimeouts.incrementAndGet();
                        }
                    } catch (final Exception ignored) {
                        // Ignore unexpected non-timeout failures.
                    }
                }
            }));
        }

        try {
            Thread.sleep(1_500);
            running.set(false);
            for (final Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
        } finally {
            running.set(false);
            executor.shutdownNow();
        }

        final int expectedDelta = concurrentCallTimeouts.get();
        final int httpRequests = findAll(anyRequestedFor(anyUrl())).size();
        assertThat(expectedDelta)
            .as("concurrent phase must produce call-level timeouts")
            .isGreaterThan(0);
        assertThat(httpRequests)
            .as("call-level timeouts must occur before HTTP attempts reach S3")
            .isLessThan(expectedDelta);
        assertThat((double) getMetric("configured-timeout-errors-total").metricValue() - baselineGlobal)
            .isEqualTo((double) expectedDelta);
        assertThat(metricValueOrZero("configured-timeout-errors-total", getObjectTags) - baselineGetObject)
            .isEqualTo((double) expectedDelta);
    }

    private KafkaMetric getMetric(final String metricName) {
        return metrics.metric(metrics.metricName(metricName, S3_CLIENT_METRICS));
    }

    private double metricValueOrZero(final String metricName, final Map<String, String> tags) {
        final KafkaMetric metric = metrics.metric(metrics.metricName(metricName, S3_CLIENT_METRICS, "", tags));
        return metric == null ? 0.0 : (double) metric.metricValue();
    }
}
