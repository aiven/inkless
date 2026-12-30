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
package io.aiven.inkless.control_plane.postgres;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.server.metrics.KafkaMetricsGroup;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;

import com.yammer.metrics.core.Gauge;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.control_plane.CommitBatchRequest;
import io.aiven.inkless.control_plane.CommitBatchResponse;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;
import io.aiven.inkless.control_plane.CreateTopicAndPartitionsRequest;
import io.aiven.inkless.test_utils.InklessPostgreSQLContainer;
import io.aiven.inkless.test_utils.PostgreSQLTestContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers
class PostgresControlPlaneCommitCircuitBreakerTest {
    private static final int BROKER_ID = 1;
    private static final String TOPIC = "commit-circuit-topic";
    private static final Uuid TOPIC_ID = new Uuid(303, 404);
    private static final TopicIdPartition TP0 = new TopicIdPartition(TOPIC_ID, 0, TOPIC);
    // AbstractControlPlane filters out batches for the zero topic ID before they reach the database.
    private static final String BREAKER_OPEN_MESSAGE = "commit circuit breaker is open";
    private static final TopicIdPartition UNKNOWN_TP = new TopicIdPartition(Uuid.ZERO_UUID, 0, "unknown");

    @Container
    static InklessPostgreSQLContainer pgContainer = PostgreSQLTestContainer.container();

    private final MockTime time = new MockTime(0, 10_000L, 0);
    private String dbName;
    private LocalTcpProxy writeProxy;
    private PostgresControlPlane controlPlane;

    @BeforeEach
    void setUp() throws IOException {
        dbName = "commit_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        pgContainer.createDatabase(dbName);
        writeProxy = new LocalTcpProxy(pgContainer.getHost(), pgContainer.getMappedPort(5432));
        writeProxy.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (controlPlane != null) {
            controlPlane.close();
        }
        writeProxy.close();
    }

    @Test
    void tripsAfterThresholdRefusesCommitsWithoutReachingTheDatabaseAndRecoversViaProbe() throws Exception {
        controlPlane = openControlPlane(Map.of(
            PostgresControlPlaneConfig.COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG, "2",
            PostgresControlPlaneConfig.COMMIT_CIRCUIT_BREAKER_PROBE_INTERVAL_MS_CONFIG, "200"
        ));
        assertThat(commit("obj-0", 0, 9).errors()).isEqualTo(Errors.NONE);
        assertThat(controlPlane.isCommitCircuitOpen()).isFalse();

        writeProxy.stop();

        // Below the threshold, each commit still goes to the database and fails on its own: either
        // the transaction can't start or the pooled connection is dead, depending on whether Hikari
        // revalidates it. Neither comes from the breaker.
        assertThatThrownBy(() -> commit("obj-1", 10, 19))
            .hasMessageNotContaining(BREAKER_OPEN_MESSAGE);
        assertThat(controlPlane.isCommitCircuitOpen()).isFalse();

        // A file with no valid batches never reaches the database, so it must not reset the
        // failure count: the next failure still trips the breaker.
        assertThat(commit("obj-unknown-1", UNKNOWN_TP, 0, 9).errors()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);

        assertThatThrownBy(() -> commit("obj-2", 10, 19))
            .hasMessageNotContaining(BREAKER_OPEN_MESSAGE);
        assertThat(controlPlane.isCommitCircuitOpen()).isTrue();
        assertThat(gaugeIntValue("CommitCircuitOpen")).isEqualTo(1);

        // While open, the commit fails before it reaches the database, so the caller may delete
        // the object directly.
        assertThatThrownBy(() -> commit("obj-3", 10, 19))
            .isInstanceOf(ControlPlaneUnavailableException.class)
            .hasMessageContaining(BREAKER_OPEN_MESSAGE);
        assertThat(commit("obj-unknown-2", UNKNOWN_TP, 0, 9).errors()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);

        writeProxy.start();
        await().atMost(10, TimeUnit.SECONDS).until(() -> !controlPlane.isCommitCircuitOpen());
        assertThat(gaugeIntValue("CommitCircuitOpen")).isZero();

        final CommitBatchResponse recovered = commit("obj-4", 10, 19);
        assertThat(recovered.errors()).isEqualTo(Errors.NONE);
        assertThat(recovered.assignedBaseOffset()).isEqualTo(10L);
    }

    @Test
    void zeroThresholdDisablesTheBreaker() throws Exception {
        controlPlane = openControlPlane(Map.of(
            PostgresControlPlaneConfig.COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG, "0"
        ));
        assertThat(controlPlane.commitCircuitBreaker()).isNull();

        writeProxy.stop();
        for (int i = 0; i < 3; i++) {
            final String objectKey = "obj-" + i;
            assertThatThrownBy(() -> commit(objectKey, 0, 9))
                .hasMessageNotContaining(BREAKER_OPEN_MESSAGE);
        }
        assertThat(controlPlane.isCommitCircuitOpen()).isFalse();
    }

    @Test
    void commitThatCannotStartItsTransactionIsReportedAsUnavailable() throws Exception {
        controlPlane = openControlPlane(Map.of(
            PostgresControlPlaneConfig.COMMIT_CIRCUIT_BREAKER_FAILURE_THRESHOLD_CONFIG, "0"
        ));
        assertThat(commit("obj-0", 0, 9).errors()).isEqualTo(Errors.NONE);

        writeProxy.stop();
        // Wait past Hikari's 500 ms alive-bypass window, so the pool revalidates the dead pooled
        // connection, evicts it, and has to open a new one, which the stopped proxy refuses.
        Thread.sleep(1_000L);

        // commit_file is never sent, so the caller may delete the uploaded object directly.
        assertThatThrownBy(() -> commit("obj-1", 10, 19))
            .isInstanceOf(ControlPlaneUnavailableException.class)
            .hasMessageContaining("the commit transaction could not start");
    }

    private PostgresControlPlane openControlPlane(final Map<String, String> extraConfigs) {
        final String directUrl = pgContainer.getUserJdbcUrl();
        final String proxiedUrl = "jdbc:postgresql://127.0.0.1:" + writeProxy.port() + "/" + dbName;
        final Map<String, String> configs = new HashMap<>();
        configs.put("connection.string", directUrl);
        configs.put("username", pgContainer.getUsername());
        configs.put("password", pgContainer.getPassword());
        configs.put("write.connection.string", proxiedUrl);
        configs.put("write.username", pgContainer.getUsername());
        configs.put("write.password", pgContainer.getPassword());
        configs.put("write.max.connections", "2");
        configs.put("write.connection.pool.timeout.ms", "500");
        configs.put("write.tcp.connect.timeout.ms", "1000");
        configs.put("write.socket.timeout.ms", "1000");
        configs.putAll(extraConfigs);
        final PostgresControlPlane cp = new PostgresControlPlane(time);
        cp.configure(configs);
        cp.createTopicAndPartitions(Set.of(new CreateTopicAndPartitionsRequest(TOPIC_ID, TOPIC, 1)));
        return cp;
    }

    private CommitBatchResponse commit(final String objectKey, final long baseOffset, final long lastOffset) {
        return commit(objectKey, TP0, baseOffset, lastOffset);
    }

    private CommitBatchResponse commit(
        final String objectKey,
        final TopicIdPartition topicIdPartition,
        final long baseOffset,
        final long lastOffset
    ) {
        final List<CommitBatchResponse> responses = controlPlane.commitFile(
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            1024L,
            List.of(CommitBatchRequest.of(
                0, topicIdPartition, 0, 256, baseOffset, lastOffset, 1_000L, TimestampType.CREATE_TIME
            ))
        );
        return responses.get(0);
    }

    private static int gaugeIntValue(final String name) {
        final KafkaMetricsGroup group = new KafkaMetricsGroup(
            PostgresControlPlane.class.getPackageName(), PostgresControlPlane.class.getSimpleName());
        return (int) ((Gauge<?>) KafkaYammerMetrics.defaultRegistry().allMetrics()
            .get(group.metricName(name, Map.of()))).value();
    }
}
