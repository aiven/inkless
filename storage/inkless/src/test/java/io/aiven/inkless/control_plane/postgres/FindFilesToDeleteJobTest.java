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

import org.apache.kafka.common.utils.Time;

import org.flywaydb.core.api.FlywayException;
import org.jooq.SQLDialect;
import org.jooq.conf.ParamType;
import org.jooq.generated.enums.FileStateT;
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
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.control_plane.FileReason;
import io.aiven.inkless.control_plane.FileToDelete;
import io.aiven.inkless.test_utils.InklessPostgreSQLContainer;
import io.aiven.inkless.test_utils.PostgreSQLTestContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jooq.generated.Tables.FILES;

@Testcontainers
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
class FindFilesToDeleteJobTest {
    @Container
    static final InklessPostgreSQLContainer pgContainer = PostgreSQLTestContainer.container();
    
    static final int BROKER_ID = 11;
    static final Instant COMMITTED_AT = Instant.ofEpochMilli(12345);
    static final Instant MARKED_FOR_DELETION_AT = Instant.ofEpochMilli(123456);

    @Mock
    Time time;

    @BeforeEach
    void setUp(final TestInfo testInfo) throws SQLException {
        pgContainer.createDatabase(testInfo);
        pgContainer.migrate();
    }

    @AfterEach
    void tearDown() {
        pgContainer.tearDown();
    }

    @Test
    void returnsEligibleFile() {
        final FileToDelete eligible = insertDeletingFile("a1", MARKED_FOR_DELETION_AT);

        final FindFilesToDeleteJob job = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), MARKED_FOR_DELETION_AT.plusMillis(1), 0, duration -> {});
        assertThat(job.call()).containsExactly(eligible);
    }

    @Test
    void excludesFileStillInGracePeriod() {
        insertDeletingFile("a1", MARKED_FOR_DELETION_AT);

        // markedBefore is exclusive: a file marked at exactly the boundary is not yet eligible.
        final FindFilesToDeleteJob job = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), MARKED_FOR_DELETION_AT, 0, duration -> {});
        assertThat(job.call()).isEmpty();
    }

    @Test
    void honoursLimit() {
        insertDeletingFile("a1", MARKED_FOR_DELETION_AT);
        insertDeletingFile("a2", MARKED_FOR_DELETION_AT);
        insertDeletingFile("a3", MARKED_FOR_DELETION_AT);
        final Instant markedBefore = MARKED_FOR_DELETION_AT.plusMillis(1);

        final FindFilesToDeleteJob bounded = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), markedBefore, 2, duration -> {});
        assertThat(bounded.call()).hasSize(2);

        final FindFilesToDeleteJob unbounded = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), markedBefore, 0, duration -> {});
        assertThat(unbounded.call()).hasSize(3);
    }

    @Test
    void returnsOnlyEligibleFilesWhenMixed() {
        final Instant markedBefore = MARKED_FOR_DELETION_AT.plusMillis(1);
        final FileToDelete eligible1 = insertDeletingFile("a1", MARKED_FOR_DELETION_AT);
        final FileToDelete eligible2 = insertDeletingFile("a2", MARKED_FOR_DELETION_AT);
        insertDeletingFile("b1", markedBefore);
        insertDeletingFile("b2", markedBefore.plusMillis(1));

        final FindFilesToDeleteJob unbounded = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), markedBefore, 0, duration -> {});
        assertThat(unbounded.call()).containsExactlyInAnyOrder(eligible1, eligible2);

        // The limit applies after the grace-period predicate: ineligible rows must not consume slots,
        // otherwise a backlog of freshly marked files would starve the eligible ones.
        final FindFilesToDeleteJob bounded = new FindFilesToDeleteJob(
            time, pgContainer.getJooqCtx(), markedBefore, 2, duration -> {});
        assertThat(bounded.call()).hasSize(2);
    }

    @Test
    void usesCoveringIndexOnlyScanAndDropsOldIndex() throws SQLException {
        // Seed enough active rows that PostgreSQL strongly prefers the partial covering index over
        // a sequential scan, and vacuum so the visibility map lets the scan avoid heap fetches.
        try (final Connection connection = pgContainer.getDataSource().getConnection()) {
            final var dsl = DSL.using(connection, SQLDialect.POSTGRES);
            var insertCommitted = dsl.insertInto(FILES,
                FILES.OBJECT_KEY, FILES.FORMAT, FILES.REASON, FILES.STATE, FILES.UPLOADER_BROKER_ID,
                FILES.COMMITTED_AT, FILES.MARKED_FOR_DELETION_AT, FILES.SIZE);
            for (int i = 0; i < 2000; i++) {
                insertCommitted = insertCommitted.values(
                    "committed-" + i, (short) ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT.id, FileReason.PRODUCE,
                    FileStateT.uploaded, BROKER_ID, COMMITTED_AT, null, 1000L);
            }
            insertCommitted.execute();

            var insertDeleting = dsl.insertInto(FILES,
                FILES.OBJECT_KEY, FILES.FORMAT, FILES.REASON, FILES.STATE, FILES.UPLOADER_BROKER_ID,
                FILES.COMMITTED_AT, FILES.MARKED_FOR_DELETION_AT, FILES.SIZE);
            for (int i = 0; i < 100; i++) {
                insertDeleting = insertDeleting.values(
                    "deleting-" + i, (short) ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT.id, FileReason.PRODUCE,
                    FileStateT.deleting, BROKER_ID, COMMITTED_AT, MARKED_FOR_DELETION_AT.plusMillis(i), 1000L);
            }
            insertDeleting.execute();
            connection.commit();

            // VACUUM can't run inside a transaction block.
            connection.setAutoCommit(true);
            try (final Statement st = connection.createStatement()) {
                st.execute("VACUUM ANALYZE files");
            }

            final List<String> indexNames = new ArrayList<>();
            try (final PreparedStatement ps = connection.prepareStatement(
                "SELECT indexname FROM pg_indexes WHERE tablename = 'files'");
                 final ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    indexNames.add(rs.getString(1));
                }
            }
            assertThat(indexNames)
                .contains("files_by_marked_for_deletion_deleting_covering_idx")
                .doesNotContain("files_by_marked_for_deletion_deleting_idx");

            final FindFilesToDeleteJob job = new FindFilesToDeleteJob(
                time, pgContainer.getJooqCtx(), MARKED_FOR_DELETION_AT.plusMillis(50), 25, duration -> {});
            // Test the parameterized SQL under `force_generic_plan` so the test catches bind-parameter
            // mismatches against the partial index's WHERE state = 'deleting' predicate.
            final var query = job.buildQuery();
            final String indexedSql = query.getSQL(ParamType.INDEXED);
            assertThat(indexedSql).contains("'deleting'");
            final String preparedSql = toPostgresParams(indexedSql);
            final StringBuilder planJson = new StringBuilder();
            connection.setAutoCommit(false);
            try (final Statement st = connection.createStatement()) {
                st.execute("SET LOCAL plan_cache_mode = force_generic_plan");
                st.execute("PREPARE find_files_plan AS " + preparedSql);
                try (final ResultSet rs = st.executeQuery(
                    "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE find_files_plan("
                        + "'" + MARKED_FOR_DELETION_AT.plusMillis(50) + "'::timestamptz, 25)")) {
                    while (rs.next()) {
                        planJson.append(rs.getString(1));
                    }
                }
                st.execute("DEALLOCATE find_files_plan");
            } finally {
                connection.rollback();
            }
            final String plan = planJson.toString();
            assertThat(plan)
                .contains("\"Node Type\": \"Index Only Scan\"")
                .contains("\"Index Name\": \"files_by_marked_for_deletion_deleting_covering_idx\"")
                .contains("\"Heap Fetches\": 0");
        }
    }

    @Test
    void invalidPreCreatedCoveringIndexFailsMigrationAndPreservesOldIndex(final TestInfo testInfo) throws SQLException {
        pgContainer.tearDown();
        pgContainer.createEmptyDatabase(testInfo);
        pgContainer.migrate("36");

        // Simulate a failed pre-upgrade CREATE INDEX CONCURRENTLY that left an INVALID index with V37's name.
        try (final Connection connection = pgContainer.getDataSource().getConnection();
             final Statement st = connection.createStatement()) {
            st.execute("CREATE INDEX files_by_marked_for_deletion_deleting_covering_idx "
                + "ON files (marked_for_deletion_at) INCLUDE (object_key) WHERE state = 'deleting'");
            st.execute("UPDATE pg_index SET indisvalid = false "
                + "WHERE indexrelid = 'files_by_marked_for_deletion_deleting_covering_idx'::regclass");
            connection.commit();
        }

        assertThatThrownBy(pgContainer::migrate)
            .isInstanceOf(FlywayException.class)
            .hasMessageContaining("V37 covering partial index is missing or invalid");
        assertThat(filesIndexNames()).contains("files_by_marked_for_deletion_deleting_idx");

        // Dropping the invalid index lets the next migrate() run V37 and V38 cleanly without flyway repair.
        try (final Connection connection = pgContainer.getDataSource().getConnection();
             final Statement st = connection.createStatement()) {
            st.execute("DROP INDEX files_by_marked_for_deletion_deleting_covering_idx");
            connection.commit();
        }

        pgContainer.migrate();
        assertThat(filesIndexNames())
            .contains("files_by_marked_for_deletion_deleting_covering_idx")
            .doesNotContain("files_by_marked_for_deletion_deleting_idx");
    }

    @Test
    void prebuiltCoveringIndexSkipsShareLockOnFilesDuringV37(final TestInfo testInfo) throws SQLException {
        pgContainer.tearDown();
        pgContainer.createEmptyDatabase(testInfo);
        pgContainer.migrate("36");

        try (final Connection setupConn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword());
             final Statement st = setupConn.createStatement()) {
            st.execute("CREATE INDEX files_by_marked_for_deletion_deleting_covering_idx "
                + "ON files (marked_for_deletion_at) INCLUDE (object_key) WHERE state = 'deleting'");
        }

        // Hold a writer lock (ROW EXCLUSIVE) on `files` that conflicts with CREATE INDEX's SHARE lock.
        // V37 must reuse the valid prebuilt index without waiting on or hitting `lock_timeout`.
        try (final Connection writerConn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword());
             final Statement writerSt = writerConn.createStatement()) {
            writerConn.setAutoCommit(false);
            writerSt.execute("LOCK TABLE files IN ROW EXCLUSIVE MODE");
            pgContainer.migrate("37");
            writerConn.rollback();
        }

        pgContainer.migrate();
        assertThat(filesIndexNames())
            .contains("files_by_marked_for_deletion_deleting_covering_idx")
            .doesNotContain("files_by_marked_for_deletion_deleting_idx");
    }

    private List<String> filesIndexNames() throws SQLException {
        final List<String> indexNames = new ArrayList<>();
        try (final Connection connection = pgContainer.getDataSource().getConnection();
             final PreparedStatement ps = connection.prepareStatement(
                 "SELECT indexname FROM pg_indexes WHERE tablename = 'files'");
             final ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                indexNames.add(rs.getString(1));
            }
        }
        return indexNames;
    }

    private static String toPostgresParams(final String jdbcSql) {
        final StringBuilder out = new StringBuilder(jdbcSql.length() + 8);
        int paramIndex = 1;
        for (int i = 0; i < jdbcSql.length(); i++) {
            final char c = jdbcSql.charAt(i);
            if (c == '?') {
                out.append('$').append(paramIndex++);
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private FileToDelete insertDeletingFile(final String objectKey, final Instant markedForDeletionAt) {
        // The container's DataSource has autoCommit=false; commit so the job's connection sees the row.
        try (final Connection connection = pgContainer.getDataSource().getConnection()) {
            DSL.using(connection, SQLDialect.POSTGRES).insertInto(FILES,
                FILES.OBJECT_KEY, FILES.FORMAT, FILES.REASON, FILES.STATE, FILES.UPLOADER_BROKER_ID,
                FILES.COMMITTED_AT, FILES.MARKED_FOR_DELETION_AT, FILES.SIZE
            ).values(
                objectKey, (short) ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT.id, FileReason.PRODUCE, FileStateT.deleting,
                BROKER_ID, COMMITTED_AT, markedForDeletionAt, 1000L
            ).execute();
            connection.commit();
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }
        return new FileToDelete(objectKey, markedForDeletionAt);
    }
}
