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

import org.apache.kafka.common.config.ConfigException;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PostgresControlPlaneConfigTest {
    @Test
    void fullConfig() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "password", "password",
                "max.connections", "11",
                "connection.pool.timeout.ms", "501",
                "tcp.connect.timeout.ms", "502",
                "socket.timeout.ms", "503",
                "batch.coalescing.enabled", "false"
            )
        );

        assertThat(config.connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless");
        assertThat(config.username()).isEqualTo("username");
        assertThat(config.password()).isEqualTo("password");
        assertThat(config.maxConnections()).isEqualTo(11);
        assertThat(config.connectionPoolTimeoutMs()).isEqualTo(501);
        assertThat(config.tcpConnectTimeoutMs()).isEqualTo(502);
        assertThat(config.socketTimeoutMs()).isEqualTo(503);
        assertThat(config.batchCoalescingEnabled()).isFalse();
    }

    @Test
    void minimalConfig() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "password", "password"
            )
        );

        assertThat(config.connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless");
        assertThat(config.username()).isEqualTo("username");
        assertThat(config.password()).isEqualTo("password");
        assertThat(config.maxConnections()).isEqualTo(10);
        assertThat(config.connectionPoolTimeoutMs()).isEqualTo(5000);
        assertThat(config.tcpConnectTimeoutMs()).isEqualTo(5000);
        assertThat(config.socketTimeoutMs()).isEqualTo(5000);
        assertThat(config.batchCoalescingEnabled()).isTrue();
        assertThat(config.standbyFallbackMaxConcurrent()).isEqualTo(0);
        assertThat(config.standbyCircuitBreakerFailureThreshold()).isEqualTo(3);
        assertThat(config.standbyCircuitBreakerProbeIntervalMs()).isEqualTo(10_000L);
        assertThat(config.commitCircuitBreakerFailureThreshold()).isEqualTo(3);
        assertThat(config.commitCircuitBreakerProbeIntervalMs()).isEqualTo(1_000L);

        // ensure read/write configs are null when not set
        config.initializeReadWriteConfigs();
        assertThat(config.readConfig()).isNull();
        assertThat(config.readPrimaryConfig()).isNull();
        assertThat(config.writeConfig()).isNull();
    }

    @Test
    void connectionStringMissing() {
        final Map<String, String> configs = Map.of(
            "username", "username",
            "password", "password"
        );

        final ConfigException exception = assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(configs));
        assertEquals("Missing required configuration \"connection.string\" which has no default value.", exception.getMessage());
    }

    @Test
    void usernameMissing() {
        final Map<String, String> configs = Map.of(
            "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
            "password", "password"
        );

        final ConfigException exception = assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(configs));
        assertEquals("Missing required configuration \"username\" which has no default value.", exception.getMessage());
    }

    @Test
    void defaultPassword() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username"
            )
        );
        assertThat(config.password()).isNull();
    }

    @Test
    void controlPlaneConfigDefIncludesBatchCoalescing() {
        final var names = PostgresControlPlaneConfig.configDef().names();
        assertThat(names).contains(
            PostgresControlPlaneConfig.BATCH_COALESCING_ENABLED_CONFIG,
            PostgresConnectionConfig.CONNECTION_STRING_CONFIG);
    }

    @Test
    void connectionConfigDefExcludesBatchCoalescing() {
        final var names = PostgresConnectionConfig.connectionConfigDef().names();
        assertThat(names).contains(PostgresConnectionConfig.CONNECTION_STRING_CONFIG);
        assertThat(names).doesNotContain(PostgresControlPlaneConfig.BATCH_COALESCING_ENABLED_CONFIG);
    }

    @Test
    void readWriteOverridesIgnoreBatchCoalescing() {
        final Map<String, String> configs = new HashMap<>();
        configs.putAll(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "password", "password"
            )
        );
        configs.putAll(
            Map.of(
                "read.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-read",
                "read.username", "username-r",
                "read.password", "password-r",
                "read." + PostgresControlPlaneConfig.BATCH_COALESCING_ENABLED_CONFIG, "false"
            )
        );

        final var config = new PostgresControlPlaneConfig(configs);
        config.initializeReadWriteConfigs();

        // The read override is parsed with the connection-only def, so batch.coalescing.enabled
        // is not a known key and never lands in the parsed values.
        assertThat(config.readConfig()).isNotNull();
        assertThat(config.readConfig().values()).doesNotContainKey(
            PostgresControlPlaneConfig.BATCH_COALESCING_ENABLED_CONFIG);
    }

    @Test
    void writeReadConfigs() {
        // given a config with read/write settings
        final Map<String, String> configs = new HashMap<>();
        configs.putAll(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "password", "password"
            )
        );
        configs.putAll(
            Map.of(
                "read.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-read",
                "read.username", "username-r",
                "read.password", "password-r",
                "read.max.connections", "20"
            )
        );
        configs.putAll(
            Map.of(
                "write.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-write",
                "write.username", "username-w",
                "write.password", "password-w",
                "write.max.connections", "15"
            )
        );
        // when configs are initialized
        final var config = new PostgresControlPlaneConfig(configs);
        config.initializeReadWriteConfigs();

        // then read/write configs are properly set
        assertThat(config.connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless");
        assertThat(config.username()).isEqualTo("username");
        assertThat(config.password()).isEqualTo("password");
        assertThat(config.readConfig()).isNotNull();
        assertThat(config.readConfig().connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless-read");
        assertThat(config.readConfig().username()).isEqualTo("username-r");
        assertThat(config.readConfig().password()).isEqualTo("password-r");
        assertThat(config.writeConfig()).isNotNull();
        assertThat(config.writeConfig().connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless-write");
        assertThat(config.writeConfig().username()).isEqualTo("username-w");
        assertThat(config.writeConfig().password()).isEqualTo("password-w");
        assertThat(config.readPrimaryConfig()).isNull();
    }

    @Test
    void readAndReadPrimaryConfigsAreIsolated() {
        final Map<String, String> configs = new HashMap<>();
        configs.putAll(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "password", "password"
            )
        );
        configs.putAll(
            Map.of(
                "read.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-read",
                "read.username", "username-r",
                "read.password", "password-r",
                "read.max.connections", "20"
            )
        );
        configs.putAll(
            Map.of(
                "read.primary.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-read-primary",
                "read.primary.username", "username-rp",
                "read.primary.password", "password-rp",
                "read.primary.max.connections", "12"
            )
        );

        final var config = new PostgresControlPlaneConfig(configs);
        config.initializeReadWriteConfigs();

        assertThat(config.readConfig()).isNotNull();
        assertThat(config.readConfig().connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless-read");
        assertThat(config.readConfig().username()).isEqualTo("username-r");
        assertThat(config.readConfig().password()).isEqualTo("password-r");
        assertThat(config.readConfig().maxConnections()).isEqualTo(20);
        assertThat(config.readConfig().unused()).isEmpty();

        assertThat(config.readPrimaryConfig()).isNotNull();
        assertThat(config.readPrimaryConfig().connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless-read-primary");
        assertThat(config.readPrimaryConfig().username()).isEqualTo("username-rp");
        assertThat(config.readPrimaryConfig().password()).isEqualTo("password-rp");
        assertThat(config.readPrimaryConfig().maxConnections()).isEqualTo(12);
        assertThat(config.readPrimaryConfig().unused()).isEmpty();
    }

    @Test
    void readPrimaryOnlyDoesNotPopulateReadConfig() {
        final Map<String, String> configs = Map.of(
            "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
            "username", "username",
            "password", "password",
            "read.primary.connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless-read-primary",
            "read.primary.username", "username-rp",
            "read.primary.password", "password-rp"
        );

        final var config = new PostgresControlPlaneConfig(configs);
        config.initializeReadWriteConfigs();

        assertThat(config.readConfig()).isNull();
        assertThat(config.readPrimaryConfig()).isNotNull();
        assertThat(config.readPrimaryConfig().connectionString()).isEqualTo("jdbc:postgresql://127.0.0.1:5432/inkless-read-primary");
    }

    @Test
    void standbyFallbackMaxConcurrentConfig() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "standby.fallback.max.concurrent", "8"
            )
        );
        assertThat(config.standbyFallbackMaxConcurrent()).isEqualTo(8);

        assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "standby.fallback.max.concurrent", "-1"
            )
        ));

        assertThat(PostgresControlPlaneConfig.defaultStandbyFallbackMaxConcurrent(30)).isEqualTo(27);
        assertThat(PostgresControlPlaneConfig.defaultStandbyFallbackMaxConcurrent(10)).isEqualTo(9);
        assertThat(PostgresControlPlaneConfig.defaultStandbyFallbackMaxConcurrent(2)).isEqualTo(1);
        assertThat(PostgresControlPlaneConfig.defaultStandbyFallbackMaxConcurrent(1)).isEqualTo(1);
    }

    @Test
    void commitCircuitBreakerConfigs() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "commit.circuit.breaker.failure.threshold", "5",
                "commit.circuit.breaker.probe.interval.ms", "250"
            )
        );
        assertThat(config.commitCircuitBreakerFailureThreshold()).isEqualTo(5);
        assertThat(config.commitCircuitBreakerProbeIntervalMs()).isEqualTo(250L);

        final var disabled = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "commit.circuit.breaker.failure.threshold", "0"
            )
        );
        assertThat(disabled.commitCircuitBreakerFailureThreshold()).isZero();

        assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "commit.circuit.breaker.failure.threshold", "-1"
            )
        ));
        assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "commit.circuit.breaker.probe.interval.ms", "99"
            )
        ));
    }

    @Test
    void standbyCircuitBreakerConfigs() {
        final var config = new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "standby.circuit.breaker.failure.threshold", "5",
                "standby.circuit.breaker.probe.interval.ms", "2500"
            )
        );
        assertThat(config.standbyCircuitBreakerFailureThreshold()).isEqualTo(5);
        assertThat(config.standbyCircuitBreakerProbeIntervalMs()).isEqualTo(2_500L);

        assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "standby.circuit.breaker.failure.threshold", "0"
            )
        ));
        assertThrows(ConfigException.class, () -> new PostgresControlPlaneConfig(
            Map.of(
                "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
                "username", "username",
                "standby.circuit.breaker.probe.interval.ms", "999"
            )
        ));
    }
}
