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
package io.aiven.inkless.config;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.MockTime;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import io.aiven.inkless.control_plane.InMemoryControlPlane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InklessConfigTest {

    private Metrics storageMetrics;

    @Test
    void publicConstructor() {
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        final Map<String, String> configs = new HashMap<>();
        configs.put("inkless.control.plane.class", controlPlaneClass);
        configs.put("inkless.object.key.prefix", "prefix/");
        configs.put("inkless.produce.commit.interval.ms", "100");
        configs.put("inkless.produce.buffer.max.bytes", "1024");
        configs.put("inkless.produce.max.upload.attempts", "5");
        configs.put("inkless.produce.upload.backoff.ms", "30");
        configs.put("inkless.storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("inkless.file.cleaner.interval.ms", "100");
        configs.put("inkless.file.cleaner.retention.period.ms", "200");
        configs.put("inkless.topic.purger.interval.ms", "150");
        configs.put("inkless.topic.purger.max.batches.per.cycle", "25");
        configs.put("inkless.consume.cache.max.count", "100");
        configs.put("inkless.consume.cache.max.bytes", "1048576");
        configs.put("inkless.consume.cache.expiration.lifespan.sec", "200");
        configs.put("inkless.consume.cache.expiration.max.idle.sec", "100");
        configs.put("inkless.produce.upload.thread.pool.size", "16");
        configs.put("inkless.produce.commit.backlog.max.files", "4");
        configs.put("inkless.fetch.data.thread.pool.size", "12");
        configs.put("inkless.fetch.metadata.thread.pool.size", "14");
        configs.put("inkless.fetch.offset.thread.pool.size", "6");
        configs.put("inkless.retention.enforcement.max.batches.per.request", "50");
        configs.put("inkless.consolidation.cleanup.interval.ms", "60000");
        configs.put("inkless.consolidation.cleanup.max.batches.per.request", "75");
        final InklessConfig config = new InklessConfig(new AbstractConfig(new ConfigDef(), configs));
        assertThat(config.controlPlaneClass()).isEqualTo(InMemoryControlPlane.class);
        assertThat(config.controlPlaneConfig()).isEqualTo(Map.of("class", controlPlaneClass));
        assertThat(config.objectKeyPrefix()).isEqualTo("prefix/");
        assertThat(config.commitInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.produceBufferMaxBytes()).isEqualTo(1024);
        assertThat(config.produceMaxUploadAttempts()).isEqualTo(5);
        assertThat(config.produceUploadBackoff()).isEqualTo(Duration.ofMillis(30));
        storageMetrics = new Metrics(new MockTime());
        assertThat(config.storage(storageMetrics)).isInstanceOf(ConfigTestStorageBackend.class);
        assertThat(config.fileCleanerInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.fileCleanerRetentionPeriod()).isEqualTo(Duration.ofMillis(200));
        assertThat(config.topicPurgerInterval()).isEqualTo(Duration.ofMillis(150));
        assertThat(config.topicPurgerMaxBatchesPerCycle()).isEqualTo(25);
        assertThat(config.cacheMaxCount()).isEqualTo(100);
        assertThat(config.cacheMaxBytes()).isEqualTo(1048576L);
        assertThat(config.cacheExpirationLifespanSec()).isEqualTo(200);
        assertThat(config.cacheExpirationMaxIdleSec()).isEqualTo(100);
        assertThat(config.produceUploadThreadPoolSize()).isEqualTo(16);
        assertThat(config.produceCommitBacklogMaxFiles()).isEqualTo(4);
        assertThat(config.fetchDataThreadPoolSize()).isEqualTo(12);
        assertThat(config.fetchMetadataThreadPoolSize()).isEqualTo(14);
        assertThat(config.fetchOffsetThreadPoolSize()).isEqualTo(6);
        assertThat(config.maxBatchesPerEnforcementRequest()).isEqualTo(50);
        assertThat(config.consolidationCleanupInterval()).isEqualTo(Duration.ofMillis(60000));
        assertThat(config.maxBatchesPerConsolidationCleanupRequest()).isEqualTo(75);
    }

    @Test
    void minimalConfig() {
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", controlPlaneClass,
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName()
            )
        );
        assertThat(config.controlPlaneClass()).isEqualTo(InMemoryControlPlane.class);
        assertThat(config.controlPlaneConfig()).isEqualTo(Map.of("class", controlPlaneClass));
        assertThat(config.objectKeyPrefix()).isEqualTo("");
        assertThat(config.commitInterval()).isEqualTo(Duration.ofMillis(250));
        assertThat(config.produceBufferMaxBytes()).isEqualTo(8 * 1024 * 1024);
        assertThat(config.produceMaxUploadAttempts()).isEqualTo(3);
        assertThat(config.produceUploadBackoff()).isEqualTo(Duration.ofMillis(10));
        assertThat(config.storage(storageMetrics)).isInstanceOf(ConfigTestStorageBackend.class);
        assertThat(config.fileCleanerInterval()).isEqualTo(Duration.ofMinutes(2));
        assertThat(config.fileCleanerRetentionPeriod()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.fileCleanerMaxFilesPerCycle()).isEqualTo(20_000);
        assertThat(config.topicPurgerInterval()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.topicPurgerMaxBatchesPerCycle()).isEqualTo(20_000);
        assertThat(config.cacheMaxCount()).isEqualTo(1000);
        assertThat(config.cacheMaxBytes()).isEqualTo(0L);
        assertThat(config.cacheExpirationLifespanSec()).isEqualTo(60);
        assertThat(config.cacheExpirationMaxIdleSec()).isEqualTo(-1);
        assertThat(config.produceUploadThreadPoolSize()).isEqualTo(8);
        assertThat(config.produceCommitBacklogMaxFiles()).isEqualTo(16);
        assertThat(config.fetchDataThreadPoolSize()).isEqualTo(32);
        assertThat(config.fetchMetadataThreadPoolSize()).isEqualTo(8);
        assertThat(config.fetchOffsetThreadPoolSize()).isEqualTo(8);
        assertThat(config.maxBatchesPerEnforcementRequest()).isEqualTo(2000);
        assertThat(config.retentionEnforcementInterval()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.consolidationCleanupInterval()).isEqualTo(Duration.ofMinutes(1));
        assertThat(config.maxBatchesPerConsolidationCleanupRequest()).isEqualTo(2000);
    }

    @Test
    void fullConfig() {
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", controlPlaneClass);
        configs.put("object.key.prefix", "prefix/");
        configs.put("produce.commit.interval.ms", "100");
        configs.put("produce.buffer.max.bytes", "1024");
        configs.put("produce.max.upload.attempts", "5");
        configs.put("produce.upload.backoff.ms", "30");
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("file.cleaner.interval.ms", "100");
        configs.put("file.cleaner.retention.period.ms", "200");
        configs.put("topic.purger.interval.ms", "150");
        configs.put("topic.purger.max.batches.per.cycle", "25");
        configs.put("consume.cache.max.count", "100");
        configs.put("consume.cache.max.bytes", "1048576");
        configs.put("consume.cache.expiration.lifespan.sec", "200");
        configs.put("consume.cache.expiration.max.idle.sec", "100");
        configs.put("produce.upload.thread.pool.size", "16");
        configs.put("fetch.data.thread.pool.size", "12");
        configs.put("fetch.metadata.thread.pool.size", "14");
        configs.put("fetch.lagging.consumer.thread.pool.size", "20");
        configs.put("fetch.lagging.consumer.threshold.ms", "240000");  // 4 minutes
        configs.put("fetch.lagging.consumer.request.rate.limit", "250");
        configs.put("retention.enforcement.max.batches.per.request", "10");
        configs.put("consolidation.cleanup.interval.ms", "75000");
        configs.put("consolidation.cleanup.max.batches.per.request", "125");
        final var config = new InklessConfig(
            configs
        );
        assertThat(config.controlPlaneClass()).isEqualTo(InMemoryControlPlane.class);
        assertThat(config.controlPlaneConfig()).isEqualTo(Map.of("class", controlPlaneClass));
        assertThat(config.objectKeyPrefix()).isEqualTo("prefix/");
        assertThat(config.commitInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.produceBufferMaxBytes()).isEqualTo(1024);
        assertThat(config.produceMaxUploadAttempts()).isEqualTo(5);
        assertThat(config.produceUploadBackoff()).isEqualTo(Duration.ofMillis(30));
        assertThat(config.storage(storageMetrics)).isInstanceOf(ConfigTestStorageBackend.class);
        assertThat(config.fileCleanerInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.fileCleanerRetentionPeriod()).isEqualTo(Duration.ofMillis(200));
        assertThat(config.topicPurgerInterval()).isEqualTo(Duration.ofMillis(150));
        assertThat(config.topicPurgerMaxBatchesPerCycle()).isEqualTo(25);
        assertThat(config.cacheMaxCount()).isEqualTo(100);
        assertThat(config.cacheMaxBytes()).isEqualTo(1048576L);
        assertThat(config.cacheExpirationLifespanSec()).isEqualTo(200);
        assertThat(config.cacheExpirationMaxIdleSec()).isEqualTo(100);
        assertThat(config.produceUploadThreadPoolSize()).isEqualTo(16);
        assertThat(config.fetchDataThreadPoolSize()).isEqualTo(12);
        assertThat(config.fetchMetadataThreadPoolSize()).isEqualTo(14);
        assertThat(config.fetchLaggingConsumerThreadPoolSize()).isEqualTo(20);
        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(240_000L);
        assertThat(config.fetchLaggingConsumerRequestRateLimit()).isEqualTo(250);
        assertThat(config.maxBatchesPerEnforcementRequest()).isEqualTo(10);
        assertThat(config.consolidationCleanupInterval()).isEqualTo(Duration.ofMillis(75000));
        assertThat(config.maxBatchesPerConsolidationCleanupRequest()).isEqualTo(125);
    }

    @Test
    void produceCommitBacklogMaxFilesNegative() {
        final Map<String, String> config = new HashMap<>();
        config.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        config.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        config.put("produce.commit.backlog.max.files", "-1");
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -1 for configuration produce.commit.backlog.max.files: Value must be at least 0");
    }

    @Test
    void objectKeyPrefixNull() {
        final Map<String, String> config = new HashMap<>();
        config.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        config.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        config.put("object.key.prefix", null);
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value null for configuration object.key.prefix: entry must be non null");
    }

    @Test
    void produceCommitIntervalZero() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "produce.commit.interval.ms", "0"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value 0 for configuration produce.commit.interval.ms: Value must be at least 1");
    }

    @Test
    void produceBufferMaxBytesZero() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "produce.buffer.max.bytes", "0"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value 0 for configuration produce.buffer.max.bytes: Value must be at least 1");
    }

    @Test
    void produceMaxUploadAttemptsZero() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "produce.max.upload.attempts", "0"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value 0 for configuration produce.max.upload.attempts: Value must be at least 1");
    }

    @Test
    void topicPurgerIntervalZero() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "topic.purger.interval.ms", "0"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value 0 for configuration topic.purger.interval.ms: Value must be at least 1");
    }

    @Test
    void topicPurgerMaxBatchesPerCycleNegative() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "topic.purger.max.batches.per.cycle", "-1"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -1 for configuration topic.purger.max.batches.per.cycle: Value must be at least 0");
    }

    @Test
    void produceMaxUploadBackoffMsNegative() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "produce.upload.backoff.ms", "-1"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -1 for configuration produce.upload.backoff.ms: Value must be at least 0");
    }

    @Test
    void controlPlaneConfiguration() {
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        final String backendClass = ConfigTestStorageBackend.class.getCanonicalName();
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", controlPlaneClass,
                "control.plane.a", "1",
                "control.plane.b", "str",
                "storage.backend.class", backendClass,
                "unrelated", "x"
            )
        );
        assertThat(config.controlPlaneConfig()).isEqualTo(Map.of(
            "class", controlPlaneClass,
            "a", "1",
            "b", "str"));
    }

    @Test
    void objectStorageConfiguration() {
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        final String backendClass = ConfigTestStorageBackend.class.getCanonicalName();
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", controlPlaneClass,
                "storage.backend.class", backendClass,
                "storage.a", "1",
                "storage.b", "str",
                "unrelated", "x"
            )
        );
        assertThat(config.storage(storageMetrics)).isInstanceOf(ConfigTestStorageBackend.class);
        final var storage = (ConfigTestStorageBackend) config.storage(storageMetrics);
        assertThat(storage.passedConfig).isEqualTo(Map.of(
            "backend.class", backendClass,
            "a", "1",
            "b", "str"));
    }

    @Test
    void objectStorageRoleOverridesSharedConfiguration() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "storage.a", "1",
                "storage.background.a", "2"
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        final var produce = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_PRODUCE);
        assertThat(background.passedConfig.get("a")).isEqualTo("2");
        assertThat(produce.passedConfig.get("a")).isEqualTo("1");
    }

    @Test
    void backgroundStorageDefaultsToLongerS3Timeouts() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName()
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        final var produce = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_PRODUCE);
        assertThat(background.passedConfig.get("s3.api.call.timeout")).isEqualTo("30000");
        assertThat(background.passedConfig.get("s3.api.call.attempt.timeout")).isEqualTo("10000");
        assertThat(background.passedConfig.get("gcs.read.timeout")).isEqualTo("10000");
        assertThat(produce.passedConfig).doesNotContainKey("s3.api.call.timeout");
        assertThat(produce.passedConfig).doesNotContainKey("gcs.read.timeout");
    }

    @Test
    void backgroundStorageTimeoutExplicitSettingsReplaceDefaults() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "storage.s3.api.call.timeout", "3000",
                "storage.s3.api.call.attempt.timeout", "1500",
                "storage.background.s3.api.call.attempt.timeout", "7000"
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        assertThat(background.passedConfig.get("s3.api.call.timeout")).isEqualTo("3000");
        assertThat(background.passedConfig.get("s3.api.call.attempt.timeout")).isEqualTo("7000");
    }

    @Test
    void backgroundStorageSharedCallTimeoutDropsS3AttemptDefault() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "storage.s3.api.call.timeout", "5000"
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        assertThat(background.passedConfig.get("s3.api.call.timeout")).isEqualTo("5000");
        assertThat(background.passedConfig).doesNotContainKey("s3.api.call.attempt.timeout");
    }

    @Test
    void backgroundStorageSharedAttemptTimeoutDropsS3CallDefault() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "storage.s3.api.call.attempt.timeout", "500"
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        assertThat(background.passedConfig.get("s3.api.call.attempt.timeout")).isEqualTo("500");
        assertThat(background.passedConfig).doesNotContainKey("s3.api.call.timeout");
    }

    @Test
    void backgroundStorageSharedGcsTimeoutKeepsS3Defaults() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "storage.gcs.read.timeout", "4000"
            )
        );
        final var background = (ConfigTestStorageBackend) config.storage(storageMetrics, InklessConfig.STORAGE_ROLE_BACKGROUND);
        assertThat(background.passedConfig.get("gcs.read.timeout")).isEqualTo("4000");
        assertThat(background.passedConfig.get("s3.api.call.timeout")).isEqualTo("30000");
        assertThat(background.passedConfig.get("s3.api.call.attempt.timeout")).isEqualTo("10000");
    }

    @Test
    void consumeCacheSizeLessThanOne() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "consume.cache.max.count", "0"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value 0 for configuration consume.cache.max.count: Value must be at least 1");
    }

    @Test
    void consumeCacheMaxBytesNegativeInvalid() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "consume.cache.max.bytes", "-1"
        );
        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("consume.cache.max.bytes")
            .hasMessageContaining("Value must be at least 0");
    }

    @Test
    void consumeCacheMaxBytesOneIsValid() {
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
                "consume.cache.max.bytes", "1"
            )
        );
        assertThat(config.cacheMaxBytes()).isEqualTo(1L);
    }

    @Test
    void laggingConsumerConfigDefaults() {
        // Test that lagging consumer configs have correct default values
        final var config = new InklessConfig(
            Map.of(
                "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
                "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName()
            )
        );

        // Default thread pool size
        assertThat(config.fetchLaggingConsumerThreadPoolSize()).isEqualTo(16);

        // Default rate limit: disabled (the lagging consumer thread pool governs the steady-state GET rate)
        assertThat(config.fetchLaggingConsumerRequestRateLimit()).isEqualTo(0);

        // Default per-partition batch cap
        assertThat(config.maxBatchesPerPartitionToFind()).isEqualTo(1024);

        // Default threshold: -1 (auto) should use heuristic: cache TTL
        // Default cache TTL is 60 seconds, so threshold should follow that
        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(60_000L);
    }

    @Test
    void laggingConsumerConfigExplicitValues() {
        // Test that explicit config values override defaults
        final Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("fetch.lagging.consumer.thread.pool.size", "32");
        configs.put("fetch.lagging.consumer.request.rate.limit", "500");
        configs.put("fetch.lagging.consumer.threshold.ms", "300000");  // 5 minutes explicit

        final var config = new InklessConfig(configs);

        assertThat(config.fetchLaggingConsumerThreadPoolSize()).isEqualTo(32);
        assertThat(config.fetchLaggingConsumerRequestRateLimit()).isEqualTo(500);
        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(300_000L);
    }

    @Test
    void laggingConsumerThreadPoolSizeCanBeZero() {
        // Test that thread pool size can be 0 (disables feature)
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.thread.pool.size", "0"
        );

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchLaggingConsumerThreadPoolSize()).isEqualTo(0);
    }

    @Test
    void laggingConsumerThreadPoolSizeNegativeInvalid() {
        // Test that negative thread pool size is invalid
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.thread.pool.size", "-1"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -1 for configuration fetch.lagging.consumer.thread.pool.size: Value must be at least 0");
    }

    @Test
    void laggingConsumerRateLimitCanBeZero() {
        // Test that rate limit can be 0 (disables rate limiting)
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.request.rate.limit", "0"
        );

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchLaggingConsumerRequestRateLimit()).isEqualTo(0);
    }

    @Test
    void laggingConsumerRateLimitNegativeInvalid() {
        // Test that negative rate limit is invalid
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.request.rate.limit", "-1"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -1 for configuration fetch.lagging.consumer.request.rate.limit: Value must be at least 0");
    }

    @Test
    void laggingConsumerThresholdAutoHeuristic() {
        // Test that threshold=-1 (auto) correctly applies cache TTL heuristic
        final Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("consume.cache.expiration.lifespan.sec", "300");  // 5 minutes
        configs.put("fetch.lagging.consumer.threshold.ms", "-1");  // auto (default)

        final var config = new InklessConfig(configs);

        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(300_000L);
    }

    @Test
    void laggingConsumerThresholdIndependentFromCacheTTL() {
        // Test that explicit threshold decouples from cache TTL
        final Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("consume.cache.expiration.lifespan.sec", "60");  // 1 minute cache
        configs.put("fetch.lagging.consumer.threshold.ms", "600000");  // 10 minutes threshold

        final var config = new InklessConfig(configs);

        // Threshold should be explicit value, not cache TTL
        assertThat(config.cacheExpirationLifespanSec()).isEqualTo(60);
        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(600_000L);  // Independent!
    }

    @Test
    void laggingConsumerThresholdBelowMinusOneInvalid() {
        // Test that threshold < -1 is invalid
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.threshold.ms", "-2"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessage("Invalid value -2 for configuration fetch.lagging.consumer.threshold.ms: Value must be at least -1");
    }

    @Test
    void laggingConsumerThresholdZeroInvalidWhenCacheEnabled() {
        // Test that threshold=0 is invalid when cache lifespan > 0
        // This prevents routing cached data to the cold path
        // Threshold=0 is explicitly rejected with a clear error message
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "consume.cache.expiration.lifespan.sec", "60",  // Default 60 seconds
            "fetch.lagging.consumer.threshold.ms", "0"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("fetch.lagging.consumer.threshold.ms")
            .hasMessageContaining("Lagging consumer threshold cannot be 0");
    }

    @Test
    void laggingConsumerThresholdZeroValidWhenCacheMinimal() {
        // Test that threshold can equal minimum cache lifespan (10 seconds)
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "consume.cache.expiration.lifespan.sec", "10",  // Minimum allowed (10 seconds)
            "fetch.lagging.consumer.threshold.ms", "10000"  // 10 seconds - equal to cache lifespan
        );

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchLaggingConsumerThresholdMs()).isEqualTo(10000L);
    }

    @Test
    void laggingConsumerThresholdZeroInvalidWhenCacheMinimal() {
        // Test that threshold=0 is invalid even with minimum cache lifespan (10 seconds)
        // This ensures threshold=0 is always invalid when cache is enabled
        // Threshold=0 is explicitly rejected with a clear error message
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "consume.cache.expiration.lifespan.sec", "10",  // Minimum allowed (10 seconds = 10000ms)
            "fetch.lagging.consumer.threshold.ms", "0"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("fetch.lagging.consumer.threshold.ms")
            .hasMessageContaining("Lagging consumer threshold cannot be 0");
    }

    @Test
    void laggingConsumerRateLimitExceedsUpperBoundInvalid() {
        // Test that rate limit exceeding upper bound (1000000) is invalid
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.lagging.consumer.request.rate.limit", "1000001"
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("fetch.lagging.consumer.request.rate.limit")
            .hasMessageContaining("Value must be no more than 1000000");
    }

    @Test
    void laggingConsumerThresholdBelowCacheLifespanInvalid() {
        // Test that threshold < cache lifespan is invalid when explicitly set
        final Map<String, String> config = new HashMap<>();
        config.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        config.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        config.put("consume.cache.expiration.lifespan.sec", "120");  // 2 minutes = 120000ms
        config.put("fetch.lagging.consumer.threshold.ms", "60000");  // 1 minute - less than cache lifespan

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("fetch.lagging.consumer.threshold.ms")
            .hasMessageContaining("must be >= cache lifespan");
    }

    @Test
    void laggingConsumerThresholdEqualToCacheLifespanValid() {
        // Test that threshold == cache lifespan is valid
        final Map<String, String> config = new HashMap<>();
        config.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        config.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        config.put("consume.cache.expiration.lifespan.sec", "60");  // 1 minute = 60000ms
        config.put("fetch.lagging.consumer.threshold.ms", "60000");  // 1 minute - equal to cache lifespan

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchLaggingConsumerThresholdMs()).isEqualTo(60_000L);
    }

    @Test
    void laggingConsumerThresholdAutoSkipsValidation() {
        // Test that threshold=-1 (auto) skips validation even if cache lifespan is large
        final Map<String, String> config = new HashMap<>();
        config.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        config.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        config.put("consume.cache.expiration.lifespan.sec", "300");  // 5 minutes
        config.put("fetch.lagging.consumer.threshold.ms", "-1");  // auto (default)

        // Should not throw - auto mode uses heuristic and skips validation
        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchLaggingConsumerThresholdMs()).isEqualTo(300_000L);
    }

    @Test
    void hedgeTotalTimeMustBeGreaterThanTtfbWhenBothEnabled() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.hedge.ttfb.threshold.ms", "500",
            "fetch.hedge.total.time.threshold.ms", "300"  // less than TTFB
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("fetch.hedge.total.time.threshold.ms")
            .hasMessageContaining("must be greater than")
            .hasMessageContaining("fetch.hedge.ttfb.threshold.ms");
    }

    @Test
    void hedgeTotalTimeEqualToTtfbInvalid() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.hedge.ttfb.threshold.ms", "500",
            "fetch.hedge.total.time.threshold.ms", "500"  // equal to TTFB
        );

        assertThatThrownBy(() -> new InklessConfig(config))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("must be greater than");
    }

    @Test
    void hedgeTotalTimeGreaterThanTtfbValid() {
        final Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", InMemoryControlPlane.class.getCanonicalName());
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("fetch.hedge.ttfb.threshold.ms", "200");
        configs.put("fetch.hedge.total.time.threshold.ms", "1000");

        final var config = new InklessConfig(configs);
        assertThat(config.fetchHedgeTtfbThresholdMs()).isEqualTo(200);
        assertThat(config.fetchHedgeTotalTimeThresholdMs()).isEqualTo(1000);
    }

    @Test
    void hedgeOnlyTtfbEnabledValid() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.hedge.ttfb.threshold.ms", "500",
            "fetch.hedge.total.time.threshold.ms", "0"  // disabled
        );

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchHedgeTtfbThresholdMs()).isEqualTo(500);
        assertThat(inklessConfig.fetchHedgeTotalTimeThresholdMs()).isEqualTo(0);
    }

    @Test
    void hedgeOnlyTotalTimeEnabledValid() {
        final Map<String, String> config = Map.of(
            "control.plane.class", InMemoryControlPlane.class.getCanonicalName(),
            "storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName(),
            "fetch.hedge.ttfb.threshold.ms", "0",  // disabled
            "fetch.hedge.total.time.threshold.ms", "1000"
        );

        final var inklessConfig = new InklessConfig(config);
        assertThat(inklessConfig.fetchHedgeTtfbThresholdMs()).isEqualTo(0);
        assertThat(inklessConfig.fetchHedgeTotalTimeThresholdMs()).isEqualTo(1000);
    }

    @Test
    void fullConfigWithLaggingConsumer() {
        // Test complete configuration including all lagging consumer settings
        final String controlPlaneClass = InMemoryControlPlane.class.getCanonicalName();
        Map<String, String> configs = new HashMap<>();
        configs.put("control.plane.class", controlPlaneClass);
        configs.put("object.key.prefix", "prefix/");
        configs.put("produce.commit.interval.ms", "100");
        configs.put("produce.buffer.max.bytes", "1024");
        configs.put("produce.max.upload.attempts", "5");
        configs.put("produce.upload.backoff.ms", "30");
        configs.put("storage.backend.class", ConfigTestStorageBackend.class.getCanonicalName());
        configs.put("file.cleaner.interval.ms", "100");
        configs.put("file.cleaner.retention.period.ms", "200");
        configs.put("consume.cache.max.count", "100");
        configs.put("consume.cache.max.bytes", "1048576");
        configs.put("consume.cache.expiration.lifespan.sec", "200");
        configs.put("consume.cache.expiration.max.idle.sec", "100");
        configs.put("produce.upload.thread.pool.size", "16");
        configs.put("fetch.data.thread.pool.size", "12");
        configs.put("fetch.metadata.thread.pool.size", "14");
        configs.put("fetch.lagging.consumer.thread.pool.size", "24");
        configs.put("fetch.lagging.consumer.threshold.ms", "240000");  // 4 minutes (must be >= cache lifespan of 200 sec)
        configs.put("fetch.lagging.consumer.request.rate.limit", "300");
        configs.put("retention.enforcement.max.batches.per.request", "10");

        final var config = new InklessConfig(configs);

        assertThat(config.controlPlaneClass()).isEqualTo(InMemoryControlPlane.class);
        assertThat(config.controlPlaneConfig()).isEqualTo(Map.of("class", controlPlaneClass));
        assertThat(config.objectKeyPrefix()).isEqualTo("prefix/");
        assertThat(config.commitInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.produceBufferMaxBytes()).isEqualTo(1024);
        assertThat(config.produceMaxUploadAttempts()).isEqualTo(5);
        assertThat(config.produceUploadBackoff()).isEqualTo(Duration.ofMillis(30));
        assertThat(config.storage(storageMetrics)).isInstanceOf(ConfigTestStorageBackend.class);
        assertThat(config.fileCleanerInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(config.fileCleanerRetentionPeriod()).isEqualTo(Duration.ofMillis(200));
        assertThat(config.cacheMaxCount()).isEqualTo(100);
        assertThat(config.cacheMaxBytes()).isEqualTo(1048576L);
        assertThat(config.cacheExpirationLifespanSec()).isEqualTo(200);
        assertThat(config.cacheExpirationMaxIdleSec()).isEqualTo(100);
        assertThat(config.produceUploadThreadPoolSize()).isEqualTo(16);
        assertThat(config.fetchDataThreadPoolSize()).isEqualTo(12);
        assertThat(config.fetchMetadataThreadPoolSize()).isEqualTo(14);
        assertThat(config.fetchLaggingConsumerThreadPoolSize()).isEqualTo(24);
        assertThat(config.fetchLaggingConsumerThresholdMs()).isEqualTo(240_000L);
        assertThat(config.fetchLaggingConsumerRequestRateLimit()).isEqualTo(300);
        assertThat(config.maxBatchesPerEnforcementRequest()).isEqualTo(10);
    }

    @Test
    void clientAzListenerMapParsesEntries() {
        final Map<String, String> configs = new HashMap<>();
        configs.put("inkless.client.az.listener.map",
            "SASL_SSL_EU_WEST_1_AZ_1=euw1-az1,SASL_SSL_EU_WEST_1_AZ_2=euw1-az2");
        final InklessConfig config = new InklessConfig(new AbstractConfig(new ConfigDef(), configs));
        assertThat(config.clientAzListenerMap()).isEqualTo(Map.of(
            "SASL_SSL_EU_WEST_1_AZ_1", "euw1-az1",
            "SASL_SSL_EU_WEST_1_AZ_2", "euw1-az2"
        ));
    }

    @Test
    void clientAzListenerMapNormalizesListenerToUpperCase() {
        final Map<String, String> configs = new HashMap<>();
        configs.put("inkless.client.az.listener.map", "sasl_ssl_us_east_1_az_1=use1-az1");
        final InklessConfig config = new InklessConfig(new AbstractConfig(new ConfigDef(), configs));
        assertThat(config.clientAzListenerMap()).isEqualTo(Map.of("SASL_SSL_US_EAST_1_AZ_1", "use1-az1"));
    }

    @Test
    void clientAzListenerMapDefaultsToEmpty() {
        final InklessConfig config = new InklessConfig(new AbstractConfig(new ConfigDef(), new HashMap<>()));
        assertThat(config.clientAzListenerMap()).isEmpty();
    }

    private InklessConfig configWithAzMap(final String value) {
        final Map<String, String> configs = new HashMap<>();
        configs.put("inkless.client.az.listener.map", value);
        return new InklessConfig(new AbstractConfig(new ConfigDef(), configs));
    }

    @Test
    void clientAzListenerMapRejectsMissingSeparator() {
        assertThatThrownBy(() -> configWithAzMap("SASL_SSL_AZ1"))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("missing the '=' separator");
    }

    @Test
    void clientAzListenerMapRejectsEmptyListener() {
        assertThatThrownBy(() -> configWithAzMap("=euw1-az1"))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("Listener name must not be empty");
    }

    @Test
    void clientAzListenerMapRejectsEmptyAz() {
        assertThatThrownBy(() -> configWithAzMap("SASL_SSL_AZ1="))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("AZ must not be empty");
    }

    @Test
    void clientAzListenerMapRejectsDuplicateListener() {
        assertThatThrownBy(() -> configWithAzMap("SASL_SSL_AZ1=euw1-az1,SASL_SSL_AZ1=euw1-az2"))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("Duplicate listener name");
    }

    @Test
    void clientAzListenerMapRejectsCaseInsensitiveDuplicateListener() {
        assertThatThrownBy(() -> configWithAzMap("SASL_SSL_AZ1=euw1-az1,sasl_ssl_az1=euw1-az2"))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("Duplicate listener name");
    }

    @Test
    void laggingConsumerMaxObjectsPerFetchDefaultsToAutoAndAcceptsPositiveOverride() {
        final InklessConfig defaultConfig = new InklessConfig(new AbstractConfig(new ConfigDef(), new HashMap<>()));
        assertThat(defaultConfig.fetchLaggingConsumerMaxObjectsPerFetch())
            .isEqualTo(InklessConfig.FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_DEFAULT);

        final Map<String, Object> explicitProps = new HashMap<>();
        explicitProps.put("inkless." + InklessConfig.FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG, 64);
        final InklessConfig explicitConfig = new InklessConfig(new AbstractConfig(new ConfigDef(), explicitProps));
        assertThat(explicitConfig.fetchLaggingConsumerMaxObjectsPerFetch()).isEqualTo(64);
    }

    @Test
    void laggingConsumerMaxObjectsPerFetchRejectsZeroAndBelowMinusOne() {
        final Map<String, Object> zeroProps = new HashMap<>();
        zeroProps.put("inkless." + InklessConfig.FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG, 0);
        assertThatThrownBy(() -> new InklessConfig(new AbstractConfig(new ConfigDef(), zeroProps)))
            .isInstanceOf(ConfigException.class)
            .hasMessageContaining("cannot be 0");

        final Map<String, Object> negativeProps = new HashMap<>();
        negativeProps.put("inkless." + InklessConfig.FETCH_LAGGING_CONSUMER_MAX_OBJECTS_PER_FETCH_CONFIG, -2);
        assertThatThrownBy(() -> new InklessConfig(new AbstractConfig(new ConfigDef(), negativeProps)))
            .isInstanceOf(ConfigException.class);
    }
}
