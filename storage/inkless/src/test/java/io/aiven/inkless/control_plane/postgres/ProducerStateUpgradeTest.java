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
package io.aiven.inkless.control_plane.postgres;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.Set;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.control_plane.CommitBatchRequest;
import io.aiven.inkless.control_plane.CommitBatchResponse;
import io.aiven.inkless.control_plane.CreateTopicAndPartitionsRequest;
import io.aiven.inkless.test_utils.InklessPostgreSQLContainer;
import io.aiven.inkless.test_utils.PostgreSQLTestContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jooq.generated.Tables.PRODUCER_STATE;

@Testcontainers
class ProducerStateUpgradeTest {
    @Container
    static final InklessPostgreSQLContainer pgContainer = PostgreSQLTestContainer.container();

    static final String SCHEMA_VERSION_BEFORE = "35";
    static final Uuid TOPIC_ID = new Uuid(10, 12);
    static final TopicIdPartition T0P0 = new TopicIdPartition(TOPIC_ID, 0, "topic0");
    static final long PRODUCER_ID = 7L;

    final MockTime time = new MockTime(0, 0L, 0L);

    @BeforeEach
    void setUp(final TestInfo testInfo) {
        pgContainer.createEmptyDatabase(testInfo);
        pgContainer.migrate(SCHEMA_VERSION_BEFORE);
        new TopicsAndPartitionsCreateJob(Time.SYSTEM, pgContainer.getJooqCtx(),
            Set.of(new CreateTopicAndPartitionsRequest(TOPIC_ID, "topic0", 1)), duration -> { }).run();
    }

    @AfterEach
    void tearDown() {
        pgContainer.tearDown();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nextBatchAfterUpgradeDeletesOlderEpochRows(final boolean coalesce) {
        commit("epoch3", coalesce, request((short) 3, 0, 4));
        commit("epoch4", coalesce, request((short) 4, 0, 4));
        assertThat(producerStateEpochs()).containsExactly((short) 3, (short) 4);

        pgContainer.migrate();
        assertThat(producerStateEpochs()).containsExactly((short) 3, (short) 4);

        assertThat(commit("epoch4-next", coalesce, request((short) 4, 5, 9)))
            .extracting(CommitBatchResponse::errors)
            .containsExactly(Errors.NONE);
        assertThat(producerStateEpochs()).containsExactly((short) 4, (short) 4);
    }

    private CommitBatchRequest request(final short epoch, final int baseSequence, final int lastSequence) {
        return CommitBatchRequest.idempotent(0, T0P0, 0, 10, 0, 4, 100, TimestampType.CREATE_TIME, PRODUCER_ID, epoch, baseSequence, lastSequence);
    }

    private List<CommitBatchResponse> commit(final String objectKey, final boolean coalesce, final CommitBatchRequest request) {
        return new CommitFileJob(time, pgContainer.getJooqCtx(), objectKey, ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            1, 10, List.of(request), coalesce, duration -> { }).call();
    }

    private List<Short> producerStateEpochs() {
        return pgContainer.getJooqCtx()
            .select(PRODUCER_STATE.PRODUCER_EPOCH)
            .from(PRODUCER_STATE)
            .where(PRODUCER_STATE.TOPIC_ID.eq(TOPIC_ID))
            .and(PRODUCER_STATE.PRODUCER_ID.eq(PRODUCER_ID))
            .orderBy(PRODUCER_STATE.ROW_ID)
            .fetchInto(Short.class);
    }
}
