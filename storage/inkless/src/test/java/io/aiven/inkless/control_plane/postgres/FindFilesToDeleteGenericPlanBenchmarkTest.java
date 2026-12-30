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

import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.conf.ParamType;
import org.jooq.generated.enums.FileStateT;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Arrays;

import io.aiven.inkless.control_plane.FileToDelete;
import io.aiven.inkless.test_utils.InklessPostgreSQLContainer;
import io.aiven.inkless.test_utils.PostgreSQLTestContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jooq.generated.Tables.FILES;

/**
 * Compares {@link FindFilesToDeleteJob} query latency and plan stability across repeated executions on
 * one pgjdbc connection with default {@code prepareThreshold=5} and {@code plan_cache_mode=auto}.
 *
 * <p>The baseline query binds {@code state = $1} as {@code varchar} via {@code CoerceViaIO} and
 * projects {@code file_id}; the inlined query runs {@link FindFilesToDeleteJob} directly with
 * {@code DSL.inline(FileStateT.deleting)}. Each scenario runs {@value #TOTAL_POLLS} consecutive polls
 * on a fresh JDBC connection so pgjdbc promotes the query to a server-side prepared statement after 5
 * calls and PostgreSQL evaluates a generic plan after 5 custom plans. Run manually with
 * {@code ./gradlew :storage:inkless:benchmarkTest --tests io.aiven.inkless.control_plane.postgres.FindFilesToDeleteGenericPlanBenchmarkTest}.
 */
@Tag("benchmark")
@Testcontainers
class FindFilesToDeleteGenericPlanBenchmarkTest {
    @Container
    static final InklessPostgreSQLContainer pgContainer = PostgreSQLTestContainer.container();

    static final int TOTAL_POLLS = 16;
    static final int LIMIT = 20_001;
    static final Instant MARKED_AT = Instant.ofEpochMilli(1_700_000_000_000L);
    static final Instant MARKED_BEFORE = MARKED_AT.plusSeconds(120);

    final Time time = new MockTime();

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
    void benchmarkBoundVsInlinedStateAcrossTableSizes() throws SQLException {
        final int[] tableSizes = {50_000, 250_000, 1_000_000};
        final double[] randomPageCosts = {1.0, 4.0};

        System.out.println();
        System.out.println("=== FindFilesToDeleteJob Generic-Plan Benchmark (pgjdbc prepareThreshold=5, plan_cache_mode=auto) ===");
        System.out.printf(
            "%-10s %-10s %-8s %-10s | %-9s %-9s | %-9s %-9s | %-8s %-8s%n",
            "files_rows", "deleting", "rpc", "variant",
            "c1..5_p50", "c1..5_max", "c11..16p50", "c11..16max",
            "seq_scan", "v25_idx");
        System.out.println("-".repeat(108));

        for (final int uploadedRows : tableSizes) {
            seedFiles(uploadedRows, 200);
            for (final double rpc : randomPageCosts) {
                final RunStats bound = runVariant(false, rpc);
                final RunStats inlined = runVariant(true, rpc);
                printRow(uploadedRows, 200, rpc, "bound($1)", bound);
                printRow(uploadedRows, 200, rpc, "inlined", inlined);
                assertThat(inlined.seqScans).isZero();
                assertThat(inlined.v25IdxScans).isEqualTo(TOTAL_POLLS);
            }
        }

        // Also measure a 25k-row deletion backlog on a 1M-row files table at `random_page_cost=1.0`.
        seedFiles(1_000_000, 25_000);
        final RunStats backlogBound = runVariant(false, 1.0);
        final RunStats backlogInlined = runVariant(true, 1.0);
        printRow(1_000_000, 25_000, 1.0, "bound($1)", backlogBound);
        printRow(1_000_000, 25_000, 1.0, "inlined", backlogInlined);
        assertThat(backlogInlined.seqScans).isZero();
        assertThat(backlogInlined.v25IdxScans).isEqualTo(TOTAL_POLLS);

        // Print exact jOOQ SQL and EXPLAIN (ANALYZE, BUFFERS) for both 200-row steady state and 25k backlog at 1M rows.
        printExplainComparison("25k backlog (1M rows)");
        seedFiles(1_000_000, 200);
        printExplainComparison("200 steady-state (1M rows)");
        System.out.println();
    }

    private void printExplainComparison(final String label) throws SQLException {
        try (final Connection conn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword())) {
            conn.setAutoCommit(false);
            final DSLContext dsl = DSL.using(conn, SQLDialect.POSTGRES);
            final String boundSql = dsl.select(FILES.FILE_ID, FILES.OBJECT_KEY, FILES.MARKED_FOR_DELETION_AT)
                .from(FILES)
                .where(FILES.STATE.eq(FileStateT.deleting))
                .and(FILES.MARKED_FOR_DELETION_AT.lessThan(MARKED_BEFORE))
                .limit(LIMIT)
                .getSQL(ParamType.INDEXED);
            final String inlinedSql = new FindFilesToDeleteJob(time, dsl, MARKED_BEFORE, LIMIT, d -> {})
                .buildQuery()
                .getSQL(ParamType.INDEXED);
            System.out.println("=== EXPLAIN (" + label + ") ===");
            System.out.println("Bound SQL:   " + boundSql);
            System.out.println("Inlined SQL: " + inlinedSql);

            try (final Statement st = conn.createStatement()) {
                st.execute("SET LOCAL random_page_cost = 1.0");
                for (final String mode : new String[]{"force_custom_plan", "force_generic_plan"}) {
                    st.execute("SET LOCAL plan_cache_mode = " + mode);
                    // Pass varchar as pgjdbc does when jOOQ binds an enum via PreparedStatement.setString.
                    st.execute("PREPARE b_plan (varchar, timestamptz, int) AS " + toPgParams(boundSql));
                    System.out.println("--- bound varchar (" + mode + ") ---");
                    try (final ResultSet rs = st.executeQuery(
                        "EXPLAIN (ANALYZE, BUFFERS) EXECUTE b_plan('deleting'::varchar, '" + MARKED_BEFORE + "'::timestamptz, " + LIMIT + ")")) {
                        while (rs.next()) {
                            System.out.println("  " + rs.getString(1));
                        }
                    }
                    st.execute("DEALLOCATE b_plan");

                    st.execute("PREPARE i_plan (timestamptz, int) AS " + toPgParams(inlinedSql));
                    System.out.println("--- inlined (" + mode + ") ---");
                    try (final ResultSet rs = st.executeQuery(
                        "EXPLAIN (ANALYZE, BUFFERS) EXECUTE i_plan('" + MARKED_BEFORE + "'::timestamptz, " + LIMIT + ")")) {
                        while (rs.next()) {
                            System.out.println("  " + rs.getString(1));
                        }
                    }
                    st.execute("DEALLOCATE i_plan");
                }
            } finally {
                conn.rollback();
            }
        }
    }

    private static String toPgParams(final String jdbcSql) {
        final StringBuilder out = new StringBuilder(jdbcSql.length() + 8);
        int idx = 1;
        for (int i = 0; i < jdbcSql.length(); i++) {
            final char c = jdbcSql.charAt(i);
            if (c == '?') {
                out.append('$').append(idx++);
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private void seedFiles(final int uploadedRows, final int deletingRows) throws SQLException {
        try (final Connection conn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword());
             final Statement st = conn.createStatement()) {
            st.execute("TRUNCATE TABLE files RESTART IDENTITY CASCADE");
            st.execute(
                "INSERT INTO files (object_key, format, reason, state, uploader_broker_id, "
                    + "committed_at, marked_for_deletion_at, size) "
                    + "SELECT 'wal/00000000-0000-0000-0000-' || lpad(g::text, 12, '0'), "
                    + "1, 'produce'::file_reason_t, 'uploaded'::file_state_t, 1, "
                    + "to_timestamp(1700000000), NULL, 4194304 "
                    + "FROM generate_series(1, " + uploadedRows + ") g");
            // Simulate real `mark_file_to_delete_v1` non-HOT UPDATE on the oldest rows.
            st.execute(
                "UPDATE files SET state = 'deleting'::file_state_t, "
                    + "marked_for_deletion_at = to_timestamp(1700000000) + (file_id * interval '1 millisecond') "
                    + "WHERE file_id <= " + deletingRows);
            st.execute("ANALYZE files");
        }
    }

    private RunStats runVariant(final boolean inlined, final double randomPageCost) throws SQLException {
        final double[] latenciesMs = new double[TOTAL_POLLS];
        final long[] before = readScanCounters();

        try (final Connection conn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword())) {
            conn.setAutoCommit(false);
            try (final Statement st = conn.createStatement()) {
                st.execute("SET random_page_cost = " + randomPageCost);
            }
            conn.commit();

            final DSLContext dsl = DSL.using(conn, SQLDialect.POSTGRES);
            for (int i = 0; i < TOTAL_POLLS; i++) {
                final long startNanos = System.nanoTime();
                if (inlined) {
                    new FindFilesToDeleteJob(time, dsl, MARKED_BEFORE, LIMIT, d -> {}).call();
                } else {
                    runBaselineBoundQuery(dsl);
                }
                conn.commit();
                latenciesMs[i] = (System.nanoTime() - startNanos) / 1_000_000.0;
            }
        }

        // Flush `pg_stat` counters before reading scan deltas across backends.
        try (final Connection conn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword());
             final Statement st = conn.createStatement()) {
            st.execute("SELECT pg_stat_force_next_flush()");
        }
        final long[] after = readScanCounters();
        return new RunStats(
            percentile(latenciesMs, 0, 5, 0.50),
            max(latenciesMs, 0, 5),
            percentile(latenciesMs, 10, TOTAL_POLLS, 0.50),
            max(latenciesMs, 10, TOTAL_POLLS),
            after[0] - before[0],
            after[1] - before[1]);
    }

    private void runBaselineBoundQuery(final DSLContext dsl) {
        dsl.select(FILES.FILE_ID, FILES.OBJECT_KEY, FILES.MARKED_FOR_DELETION_AT)
            .from(FILES)
            .where(FILES.STATE.eq(FileStateT.deleting))
            .and(FILES.MARKED_FOR_DELETION_AT.lessThan(MARKED_BEFORE))
            .limit(LIMIT)
            .fetchStream()
            .map(r -> new FileToDelete(r.get(FILES.OBJECT_KEY), r.get(FILES.MARKED_FOR_DELETION_AT)))
            .toList();
    }

    private long[] readScanCounters() throws SQLException {
        try (final Connection conn = DriverManager.getConnection(
                pgContainer.getUserJdbcUrl(), pgContainer.getUsername(), pgContainer.getPassword());
             final PreparedStatement ps = conn.prepareStatement(
                 "SELECT coalesce(t.seq_scan, 0), coalesce(i.idx_scan, 0) "
                     + "FROM pg_stat_user_tables t "
                     + "LEFT JOIN pg_stat_user_indexes i "
                     + "  ON i.relid = t.relid AND i.indexrelname = 'files_by_marked_for_deletion_deleting_idx' "
                     + "WHERE t.relname = 'files'");
             final ResultSet rs = ps.executeQuery()) {
            rs.next();
            return new long[]{rs.getLong(1), rs.getLong(2)};
        }
    }

    private static double percentile(final double[] values, final int from, final int to, final double p) {
        final double[] slice = Arrays.copyOfRange(values, from, to);
        Arrays.sort(slice);
        final int idx = Math.min(slice.length - 1, (int) Math.floor(p * slice.length));
        return slice[idx];
    }

    private static double max(final double[] values, final int from, final int to) {
        double m = 0.0;
        for (int i = from; i < to; i++) {
            m = Math.max(m, values[i]);
        }
        return m;
    }

    private static void printRow(final int rows,
                                 final int deleting,
                                 final double rpc,
                                 final String variant,
                                 final RunStats s) {
        System.out.printf(
            "%-10d %-10d %-8.1f %-10s | %7.2fms %7.2fms | %8.2fms %8.2fms | %-8d %-8d%n",
            rows, deleting, rpc, variant,
            s.earlyP50Ms, s.earlyMaxMs, s.lateP50Ms, s.lateMaxMs,
            s.seqScans, s.v25IdxScans);
    }

    private record RunStats(
        double earlyP50Ms,
        double earlyMaxMs,
        double lateP50Ms,
        double lateMaxMs,
        long seqScans,
        long v25IdxScans
    ) {}
}
