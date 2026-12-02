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
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.Time;

import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.generated.enums.FileStateT;
import org.jooq.generated.enums.PruneBatchesBelowHighestTieredOffsetErrorV1;
import org.jooq.generated.tables.records.BatchesRecord;
import org.jooq.generated.tables.records.LogsRecord;
import org.jooq.generated.udt.DeleteRecordsResponseV1;
import org.jooq.generated.udt.PruneBatchesBelowHighestTieredOffsetResponseV1;
import org.jooq.generated.udt.records.DeleteRecordsRequestV1Record;
import org.jooq.generated.udt.records.PruneBatchesBelowHighestTieredOffsetRequestV1Record;
import org.jooq.generated.udt.records.PruneBatchesBelowHighestTieredOffsetResponseV1Record;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.control_plane.CommitBatchRequest;
import io.aiven.inkless.control_plane.CreateTopicAndPartitionsRequest;
import io.aiven.inkless.control_plane.DeleteRecordsRequest;
import io.aiven.inkless.test_utils.InklessPostgreSQLContainer;
import io.aiven.inkless.test_utils.PostgreSQLTestContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.jooq.generated.Tables.DELETE_RECORDS_V1;
import static org.jooq.generated.Tables.FILES;
import static org.jooq.generated.Tables.PRUNE_BATCHES_BELOW_HIGHEST_TIERED_OFFSET_V1;

@Testcontainers
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
class PruneBatchesBelowHighestTieredOffsetV1Test {

    @Container
    static final InklessPostgreSQLContainer pgContainer = PostgreSQLTestContainer.container();

    static final int BROKER_ID = 7;

    static final String TOPIC = "t-prune-tier";
    static final Uuid TOPIC_ID = new Uuid(0xDEADBEEFL, 0xCAFEBABEL);
    static final TopicIdPartition T0P0 = new TopicIdPartition(TOPIC_ID, 0, TOPIC);

    static final Uuid UNKNOWN_TOPIC_ID = new Uuid(0xBADCAFEL, 0xFEEDFACE);
    static final TopicIdPartition UNKNOWN_T0P0 = new TopicIdPartition(UNKNOWN_TOPIC_ID, 0, "never-created");

    @Mock
    Time time;
    @Mock
    Consumer<Long> durationCallback;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
        pgContainer.createDatabase(testInfo);
        pgContainer.migrate();

        new TopicsAndPartitionsCreateJob(
            Time.SYSTEM,
            pgContainer.getJooqCtx(),
            Set.of(new CreateTopicAndPartitionsRequest(TOPIC_ID, TOPIC, 1)),
            durationCallback
        ).run();
    }

    @AfterEach
    void tearDown() {
        pgContainer.tearDown();
    }

    @Test
    void doesNotDeleteBatchWhenHighestTieredIsStrictlyBelowBatchLastOffset() throws Exception {
        final String objectKey = "obj-prune-keep";
        final int batchBytes = 500;
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            batchBytes,
            List.of(CommitBatchRequest.of(0, T0P0, 0, batchBytes, 0L, 100L, 1000L, TimestampType.CREATE_TIME)),
            durationCallback
        ).call();

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).hasSize(1);

        final PruneBatchesBelowHighestTieredOffsetResponseV1Record response = pruneV1(T0P0, 99L);

        assertThat(response.getError()).isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        assertThat(response.getLogStartOffset()).isEqualTo(0L);

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).hasSize(1);
        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource()).iterator().next().getLastOffset()).isEqualTo(100L);
    }

    @Test
    void deletesBatchWhenLastOffsetEqualsHighestTieredAndUpdatesDisklessStartWhenNoBatchesRemain() throws Exception {
        final String objectKey = "obj-prune-all";
        final int batchBytes = 400;
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            batchBytes,
            List.of(CommitBatchRequest.of(0, T0P0, 0, batchBytes, 0L, 10L, 1000L, TimestampType.CREATE_TIME)),
            durationCallback
        ).call();

        assertThat(singleLog().getLogStartOffset()).isEqualTo(0L);

        final PruneBatchesBelowHighestTieredOffsetResponseV1Record response = pruneV1(T0P0, 10L);

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).isEmpty();

        assertThat(response.getError()).isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        assertThat(response.getLogStartOffset()).isEqualTo(11L);

        final LogsRecord after = singleLog();
        assertThat(after.getLogStartOffset()).isEqualTo(11L);
    }

    @Test
    void deletesOnlyFullyTieredBatchesAndSetsDisklessStartToMinBaseOfRemaining() throws Exception {
        final String objectKey = "obj-prune-partial";
        final int b1 = 300;
        final int b2 = 300;
        // Non-coalescing commit so the two contiguous same-partition batches stay as two distinct rows;
        // this test asserts on per-batch prune boundaries. Coalescing (production default) would merge them.
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            b1 + b2,
            List.of(
                CommitBatchRequest.of(0, T0P0, 0, b1, 0L, 10L, 1000L, TimestampType.CREATE_TIME),
                CommitBatchRequest.of(0, T0P0, b1, b2, 11L, 25L, 1000L, TimestampType.CREATE_TIME)
            ),
            false,
            durationCallback
        ).call();

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).hasSize(2);

        pruneV1(T0P0, 10L);

        final Set<BatchesRecord> remaining = DBUtils.getAllBatches(pgContainer.getDataSource());
        assertThat(remaining).hasSize(1);
        assertThat(remaining.iterator().next().getBaseOffset()).isEqualTo(11L);
        assertThat(remaining.iterator().next().getLastOffset()).isEqualTo(25L);

        assertThat(singleLog().getLogStartOffset()).isEqualTo(11L);
    }

    @Test
    void subtractsDeletedBatchBytesFromLogByteSize() throws Exception {
        final String objectKey = "obj-prune-bytes";
        final int b1 = 300;
        final int b2 = 500;
        // Non-coalescing commit so the two contiguous same-partition batches stay as two distinct rows;
        // this test asserts on per-batch byte accounting after prune. Coalescing would merge them.
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            b1 + b2,
            List.of(
                CommitBatchRequest.of(0, T0P0, 0, b1, 0L, 10L, 1000L, TimestampType.CREATE_TIME),
                CommitBatchRequest.of(0, T0P0, b1, b2, 11L, 25L, 1000L, TimestampType.CREATE_TIME)
            ),
            false,
            durationCallback
        ).call();
        assertThat(singleLog().getByteSize()).isEqualTo(b1 + b2);

        pruneV1(T0P0, 10L);

        final LogsRecord after = singleLog();
        assertThat(after.getLogStartOffset()).isEqualTo(11L);
        assertThat(after.getByteSize()).isEqualTo(b2);
    }

    @Test
    void preservesLogStartWhenDeleteRecordsAdvancedIntoRemainingBatch() throws Exception {
        final String objectKey = "obj-prune-delete-records-partial";
        final int b1 = 300;
        final int b2 = 300;
        // Non-coalescing commit so the two contiguous same-partition batches stay as two distinct rows;
        // this test asserts on per-batch prune/delete-records interaction. Coalescing would merge them.
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            b1 + b2,
            List.of(
                CommitBatchRequest.of(0, T0P0, 0, b1, 0L, 10L, 1000L, TimestampType.CREATE_TIME),
                CommitBatchRequest.of(0, T0P0, b1, b2, 11L, 25L, 1000L, TimestampType.CREATE_TIME)
            ),
            false,
            durationCallback
        ).call();
        new DeleteRecordsJob(
            time,
            pgContainer.getJooqCtx(),
            List.of(new DeleteRecordsRequest(T0P0, 5L)),
            durationCallback
        ).call();

        final PruneBatchesBelowHighestTieredOffsetResponseV1Record response = pruneV1(T0P0, 9L);

        assertThat(response.getError()).isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        assertThat(response.getLogStartOffset()).isEqualTo(5L);
        assertThat(singleLog().getLogStartOffset()).isEqualTo(5L);
    }

    @Test
    void whenNoBatchesRemainDisklessStartIsMinOfHighWatermarkAndGreaterTieredFrontier() throws Exception {
        final String objectKey = "obj-prune-cap-hw";
        final int batchBytes = 400;
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            batchBytes,
            List.of(CommitBatchRequest.of(0, T0P0, 0, batchBytes, 0L, 10L, 1000L, TimestampType.CREATE_TIME)),
            durationCallback
        ).call();

        final LogsRecord beforePrune = singleLog();
        final long highWatermark = beforePrune.getHighWatermark();
        assertThat(highWatermark).isEqualTo(11L);

        final PruneBatchesBelowHighestTieredOffsetResponseV1Record response = pruneV1(T0P0, 100L);

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).isEmpty();

        assertThat(response.getError()).isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        assertThat(response.getLogStartOffset()).isEqualTo(highWatermark);

        final LogsRecord after = singleLog();
        assertThat(after.getLogStartOffset()).isEqualTo(highWatermark);
        assertThat(after.getLogStartOffset()).isLessThan(101L);
    }

    @Test
    void whenNoLogsRowReturnsUnknownTopicOrPartitionAndNullOffset() throws Exception {
        assertThat(DBUtils.getAllLogs(pgContainer.getDataSource()).stream()
            .noneMatch(r -> r.getTopicId().equals(UNKNOWN_TOPIC_ID))).isTrue();

        final PruneBatchesBelowHighestTieredOffsetResponseV1Record response = pruneV1(UNKNOWN_T0P0, 0L);

        assertThat(response.getTopicId()).isEqualTo(UNKNOWN_TOPIC_ID);
        assertThat(response.getError())
            .isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.unknown_topic_or_partition);
        assertThat(response.getLogStartOffset()).isNull();

        assertThat(DBUtils.getAllLogs(pgContainer.getDataSource()).stream()
            .noneMatch(r -> r.getTopicId().equals(UNKNOWN_TOPIC_ID))).isTrue();
    }

    @Test
    void interleavedPrunesMarkSharedFile() throws Exception {
        final Uuid otherTopicId = new Uuid(0xFEEDL, 0xBEEFL);
        final TopicIdPartition other = new TopicIdPartition(otherTopicId, 0, "t-prune-tier-other");
        new TopicsAndPartitionsCreateJob(
            Time.SYSTEM,
            pgContainer.getJooqCtx(),
            Set.of(new CreateTopicAndPartitionsRequest(otherTopicId, other.topic(), 1)),
            durationCallback
        ).run();
        final String objectKey = "obj-prune-shared";
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            objectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            200,
            List.of(
                CommitBatchRequest.of(0, T0P0, 0, 100, 0L, 10L, 1000L, TimestampType.CREATE_TIME),
                CommitBatchRequest.of(0, other, 100, 100, 0L, 10L, 1000L, TimestampType.CREATE_TIME)
            ),
            durationCallback
        ).call();

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Connection firstConn = pgContainer.getDataSource().getConnection()) {
            firstConn.setAutoCommit(false);
            final DSLContext firstCtx = DSL.using(firstConn, SQLDialect.POSTGRES);
            assertThat(pruneV1On(firstCtx, T0P0, 10L).getError())
                .isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);

            final int firstPid = firstCtx.resultQuery("SELECT pg_backend_pid()").fetchOne(0, Integer.class);
            final Future<PruneBatchesBelowHighestTieredOffsetResponseV1Record> second =
                executor.submit(() -> pruneV1(other, 10L));

            await().atMost(30, TimeUnit.SECONDS)
                .pollInterval(20, TimeUnit.MILLISECONDS)
                .until(() -> second.isDone() || isBlockedBy(firstPid));

            firstConn.commit();
            assertThat(second.get(30, TimeUnit.SECONDS).getError())
                .isEqualTo(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        } finally {
            executor.shutdownNow();
        }

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).isEmpty();
        assertThat(DBUtils.getAllFiles(pgContainer.getDataSource()))
            .filteredOn(file -> objectKey.equals(file.getObjectKey()))
            .singleElement()
            .satisfies(file -> assertThat(file.getState()).isEqualTo(FileStateT.deleting));
    }

    @Test
    void multiRequestPruneLocksFilesInFileIdOrder() throws Exception {
        final TopicIdPartition first = new TopicIdPartition(new Uuid(0xF1L, 0xF1L), 0, "t-prune-tier-first");
        final TopicIdPartition second = new TopicIdPartition(new Uuid(0xF2L, 0xF2L), 0, "t-prune-tier-second");
        new TopicsAndPartitionsCreateJob(
            Time.SYSTEM,
            pgContainer.getJooqCtx(),
            Set.of(
                new CreateTopicAndPartitionsRequest(first.topicId(), first.topic(), 1),
                new CreateTopicAndPartitionsRequest(second.topicId(), second.topic(), 1)
            ),
            durationCallback
        ).run();
        final String lowerObjectKey = "obj-prune-lower";
        final String higherObjectKey = "obj-prune-higher";
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            lowerObjectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            200,
            List.of(
                CommitBatchRequest.of(0, T0P0, 0, 100, 0L, 10L, 1000L, TimestampType.CREATE_TIME),
                CommitBatchRequest.of(0, first, 100, 100, 0L, 10L, 1000L, TimestampType.CREATE_TIME)
            ),
            durationCallback
        ).call();
        new CommitFileJob(
            time,
            pgContainer.getJooqCtx(),
            higherObjectKey,
            ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            BROKER_ID,
            100,
            List.of(CommitBatchRequest.of(0, second, 0, 100, 0L, 10L, 1000L, TimestampType.CREATE_TIME)),
            durationCallback
        ).call();
        final long lowerFileId = fileId(lowerObjectKey);
        final long higherFileId = fileId(higherObjectKey);
        assertThat(lowerFileId).isLessThan(higherFileId);

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Connection holderConn = pgContainer.getDataSource().getConnection()) {
            holderConn.setAutoCommit(false);
            final DSLContext holderCtx = DSL.using(holderConn, SQLDialect.POSTGRES);
            holderCtx.select(DeleteRecordsResponseV1.ERROR)
                .from(DELETE_RECORDS_V1.call(
                    Instant.EPOCH,
                    new DeleteRecordsRequestV1Record[] {
                        new DeleteRecordsRequestV1Record(T0P0.topicId(), T0P0.partition(), 11L)
                    }
                ))
                .fetch();

            final int holderPid = holderCtx.resultQuery("SELECT pg_backend_pid()").fetchOne(0, Integer.class);
            final Future<List<PruneBatchesBelowHighestTieredOffsetResponseV1Record>> prune = executor.submit(() ->
                pgContainer.getJooqCtx().transactionResult(conf -> pruneV1On(conf.dsl(),
                    new PruneBatchesBelowHighestTieredOffsetRequestV1Record(second.topicId(), second.partition(), 10L),
                    new PruneBatchesBelowHighestTieredOffsetRequestV1Record(first.topicId(), first.partition(), 10L)
                )));

            await().atMost(30, TimeUnit.SECONDS)
                .pollInterval(20, TimeUnit.MILLISECONDS)
                .until(() -> prune.isDone() || isBlockedBy(holderPid));

            holderCtx.selectOne().from(FILES).where(FILES.FILE_ID.eq(higherFileId)).forUpdate().fetch();
            holderConn.commit();
            assertThat(prune.get(30, TimeUnit.SECONDS))
                .extracting(PruneBatchesBelowHighestTieredOffsetResponseV1Record::getError)
                .containsOnly(PruneBatchesBelowHighestTieredOffsetErrorV1.none);
        } finally {
            executor.shutdownNow();
        }

        assertThat(DBUtils.getAllBatches(pgContainer.getDataSource())).isEmpty();
        assertThat(DBUtils.getAllFiles(pgContainer.getDataSource()))
            .filteredOn(file -> Set.of(lowerObjectKey, higherObjectKey).contains(file.getObjectKey()))
            .hasSize(2)
            .allSatisfy(file -> assertThat(file.getState()).isEqualTo(FileStateT.deleting));
    }

    private long fileId(final String objectKey) {
        return DBUtils.getAllFiles(pgContainer.getDataSource()).stream()
            .filter(file -> objectKey.equals(file.getObjectKey()))
            .findFirst()
            .orElseThrow()
            .getFileId();
    }

    private PruneBatchesBelowHighestTieredOffsetResponseV1Record pruneV1(final TopicIdPartition partition,
                                                                       final long highestTieredOffset) {
        return pgContainer.getJooqCtx().transactionResult(conf -> pruneV1On(conf.dsl(), partition, highestTieredOffset));
    }

    private PruneBatchesBelowHighestTieredOffsetResponseV1Record pruneV1On(final DSLContext ctx,
                                                                         final TopicIdPartition partition,
                                                                         final long highestTieredOffset) {
        final List<PruneBatchesBelowHighestTieredOffsetResponseV1Record> responses = pruneV1On(ctx,
            new PruneBatchesBelowHighestTieredOffsetRequestV1Record(
                partition.topicId(), partition.partition(), highestTieredOffset));
        assertThat(responses).hasSize(1);
        return responses.get(0);
    }

    private List<PruneBatchesBelowHighestTieredOffsetResponseV1Record> pruneV1On(
        final DSLContext ctx,
        final PruneBatchesBelowHighestTieredOffsetRequestV1Record... requests
    ) {
        return ctx.select(
                PruneBatchesBelowHighestTieredOffsetResponseV1.TOPIC_ID,
                PruneBatchesBelowHighestTieredOffsetResponseV1.PARTITION,
                PruneBatchesBelowHighestTieredOffsetResponseV1.LOG_START_OFFSET,
                PruneBatchesBelowHighestTieredOffsetResponseV1.ERROR
            ).from(PRUNE_BATCHES_BELOW_HIGHEST_TIERED_OFFSET_V1.call(Instant.EPOCH, requests))
            .fetchInto(PruneBatchesBelowHighestTieredOffsetResponseV1Record.class);
    }

    private boolean isBlockedBy(final int holderPid) {
        try (Connection connection = pgContainer.getDataSource().getConnection()) {
            final DSLContext ctx = DSL.using(connection, SQLDialect.POSTGRES);
            final Integer blocked = ctx.resultQuery(
                    "SELECT count(*) FROM pg_stat_activity WHERE " + holderPid + " = ANY(pg_blocking_pids(pid))")
                .fetchOne(0, Integer.class);
            return blocked != null && blocked > 0;
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private LogsRecord singleLog() {
        return DBUtils.getAllLogs(pgContainer.getDataSource()).stream()
            .filter(r -> r.getTopicId().equals(TOPIC_ID) && r.getPartition() == 0)
            .collect(Collectors.toSet())
            .iterator()
            .next();
    }
}
