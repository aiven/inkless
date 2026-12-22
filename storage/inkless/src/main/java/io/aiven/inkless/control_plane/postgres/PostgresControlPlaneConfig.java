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
package io.aiven.inkless.control_plane.postgres;

import org.apache.kafka.common.config.ConfigDef;

import java.util.HashMap;
import java.util.Map;

public class PostgresControlPlaneConfig extends PostgresConnectionConfig {

    public static final String READ_CONFIG_PREFIX = "read.";
    public static final String READ_PRIMARY_CONFIG_PREFIX = "read.primary.";
    public static final String WRITE_CONFIG_PREFIX = "write.";

    public static final String BATCH_COALESCING_ENABLED_CONFIG = "batch.coalescing.enabled";
    private static final String BATCH_COALESCING_ENABLED_DOC = "When true, commit_file_v2 is used to collapse contiguous "
        + "same-partition batch runs into a single batches row.";
    private static final boolean BATCH_COALESCING_ENABLED_DEFAULT = true;

    public static final String MIGRATION_TIMEOUT_MS_CONFIG = "migration.timeout.ms";
    private static final String MIGRATION_TIMEOUT_MS_DOC = "Maximum time in milliseconds that schema migration may "
        + "spend waiting on the database, applied both to socket reads and to the wait for the migration advisory "
        + "lock another broker may be holding. Distinct from " + SOCKET_TIMEOUT_MS_CONFIG + ", which bounds ordinary "
        + "queries: a migration that builds an index on a populated table legitimately runs far longer than a query, "
        + "so bounding it at the query timeout would kill it part-way through.";
    private static final long MIGRATION_TIMEOUT_MS_DEFAULT = 300_000;

    public static final String STANDBY_FALLBACK_MAX_CONCURRENT_CONFIG = "standby.fallback.max.concurrent";
    private static final String STANDBY_FALLBACK_MAX_CONCURRENT_DOC = "Maximum number of concurrent primary findBatches "
        + "calls for standby confirmation and fallback. Caps findBatches fail-fast so confirmation and fallback bursts "
        + "don't starve listOffsets, getCrossTierLogStart, and getProducerState on the read.primary pool. When set to 0, "
        + "defaults to 90% of read.primary.max.connections (at least 1), reserving the remaining headroom for non-findBatches reads.";
    private static final int STANDBY_FALLBACK_MAX_CONCURRENT_DEFAULT = 0;

    public static final String STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG =
        "standby.circuit.breaker.failure.threshold";
    private static final String STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DOC =
        "Number of consecutive standby connectivity or timeout failures before the standby circuit breaker opens "
            + "and routes findBatches calls directly to the primary read pool.";
    private static final int STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DEFAULT = 3;

    public static final String STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG =
        "standby.circuit.breaker.probe.interval.ms";
    private static final String STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DOC =
        "Delay in milliseconds between background SELECT 1 probes against the standby database while the standby "
            + "circuit breaker is open.";
    private static final long STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DEFAULT = 10_000;

    public static final String COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG =
        "commit.circuit.breaker.failure.threshold";
    private static final String COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DOC =
        "Number of consecutive connectivity or timeout failures on file commits before the commit circuit breaker "
            + "opens. While it is open, the broker refuses diskless produce requests before buffering or uploading "
            + "them, so a database that is down doesn't leave uploaded objects that no commit references. "
            + "0 disables the breaker.";
    private static final int COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DEFAULT = 3;

    public static final String COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG =
        "commit.circuit.breaker.probe.interval.ms";
    private static final String COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DOC =
        "Delay in milliseconds between background SELECT 1 probes against the write database while the commit "
            + "circuit breaker is open. The first successful probe closes the breaker, so this bounds how long "
            + "produce requests stay refused after the database recovers.";
    private static final long COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DEFAULT = 1_000;

    private PostgresConnectionConfig readConfig;
    private PostgresConnectionConfig readPrimaryConfig;
    private PostgresConnectionConfig writeConfig;

    public PostgresControlPlaneConfig(final Map<?, ?> originals) {
        super(
            configDef(),
            originals
        );
    }

    public static ConfigDef configDef() {
        return PostgresConnectionConfig.connectionConfigDef()
            .define(
                BATCH_COALESCING_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                BATCH_COALESCING_ENABLED_DEFAULT,
                ConfigDef.Importance.MEDIUM,
                BATCH_COALESCING_ENABLED_DOC
            )
            .define(
                MIGRATION_TIMEOUT_MS_CONFIG,
                ConfigDef.Type.LONG,
                MIGRATION_TIMEOUT_MS_DEFAULT,
                ConfigDef.Range.atLeast(1_000),
                ConfigDef.Importance.LOW,
                MIGRATION_TIMEOUT_MS_DOC
            )
            .define(
                STANDBY_FALLBACK_MAX_CONCURRENT_CONFIG,
                ConfigDef.Type.INT,
                STANDBY_FALLBACK_MAX_CONCURRENT_DEFAULT,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.MEDIUM,
                STANDBY_FALLBACK_MAX_CONCURRENT_DOC
            )
            .define(
                STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG,
                ConfigDef.Type.INT,
                STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DEFAULT,
                ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.MEDIUM,
                STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DOC
            )
            .define(
                STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG,
                ConfigDef.Type.LONG,
                STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DEFAULT,
                ConfigDef.Range.atLeast(1_000),
                ConfigDef.Importance.MEDIUM,
                STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DOC
            )
            .define(
                COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG,
                ConfigDef.Type.INT,
                COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DEFAULT,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.MEDIUM,
                COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_DOC
            )
            .define(
                COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG,
                ConfigDef.Type.LONG,
                COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DEFAULT,
                ConfigDef.Range.atLeast(100),
                ConfigDef.Importance.MEDIUM,
                COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_DOC
            );
    }

    public boolean batchCoalescingEnabled() {
        return getBoolean(BATCH_COALESCING_ENABLED_CONFIG);
    }

    public long migrationTimeoutMs() {
        return getLong(MIGRATION_TIMEOUT_MS_CONFIG);
    }

    public long migrationTimeoutSeconds() {
        return timeoutSeconds(migrationTimeoutMs());
    }

    public int standbyFallbackMaxConcurrent() {
        return getInt(STANDBY_FALLBACK_MAX_CONCURRENT_CONFIG);
    }

    /**
     * Returns the default concurrency limit for primary {@code findBatches} confirmation and
     * fallback calls: 90% of {@code maxConnections} (at least 1), leaving headroom for
     * {@code listOffsets}, {@code getCrossTierLogStart}, and {@code getProducerState}.
     */
    static int defaultStandbyFallbackMaxConcurrent(final int maxConnections) {
        return Math.max(1, (maxConnections * 9) / 10);
    }

    public int standbyCircuitBreakerFailureThreshold() {
        return getInt(STANDBY_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG);
    }

    public long standbyCircuitBreakerProbeIntervalMs() {
        return getLong(STANDBY_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG);
    }

    public int commitCircuitBreakerFailureThreshold() {
        return getInt(COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG);
    }

    public long commitCircuitBreakerProbeIntervalMs() {
        return getLong(COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG);
    }

    public void initializeReadWriteConfigs() {
        final Map<String, Object> readPrimaryConfigs = originalsWithPrefix(READ_PRIMARY_CONFIG_PREFIX);
        if (!readPrimaryConfigs.isEmpty()) {
            this.readPrimaryConfig = new PostgresConnectionConfig(connectionConfigDef(), readPrimaryConfigs);
        }

        // Filter out `read.primary.*` keys from `read.*` so `AbstractConfig` doesn't warn on unknown `primary.*` keys.
        final String readPrimarySubPrefix = READ_PRIMARY_CONFIG_PREFIX.substring(READ_CONFIG_PREFIX.length());
        final Map<String, Object> readConfigs = new HashMap<>();
        for (final Map.Entry<String, Object> entry : originalsWithPrefix(READ_CONFIG_PREFIX).entrySet()) {
            if (!entry.getKey().startsWith(readPrimarySubPrefix)) {
                readConfigs.put(entry.getKey(), entry.getValue());
            }
        }
        if (!readConfigs.isEmpty()) {
            this.readConfig = new PostgresConnectionConfig(connectionConfigDef(), readConfigs);
        }

        final Map<String, Object> writeConfigs = originalsWithPrefix(WRITE_CONFIG_PREFIX);
        if (!writeConfigs.isEmpty()) {
            this.writeConfig = new PostgresConnectionConfig(connectionConfigDef(), writeConfigs);
        }
    }

    public PostgresConnectionConfig readConfig() {
        return readConfig;
    }

    public PostgresConnectionConfig readPrimaryConfig() {
        return readPrimaryConfig;
    }

    public PostgresConnectionConfig writeConfig() {
        return writeConfig;
    }
}
