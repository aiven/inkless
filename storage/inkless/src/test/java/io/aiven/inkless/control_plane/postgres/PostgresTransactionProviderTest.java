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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.exception.DataAccessException;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PostgresTransactionProviderTest {
    private static final long POOL_TIMEOUT_MS = 500;

    @Test
    void defaultProviderAcquiresThreeTimesWhenBeginFails() throws SQLException {
        // Documents the upstream jOOQ behavior the provider works around. If this starts failing after a
        // jOOQ upgrade, check whether `PostgresTransactionProvider` is still needed.
        final DataSource dataSource = failingDataSource();

        runFailingTransaction(DSL.using(dataSource, SQLDialect.POSTGRES));

        verifyGetConnectionCalls(dataSource, 3);
    }

    @Test
    void acquiresOnceWhenBeginFails() throws SQLException {
        final DataSource dataSource = failingDataSource();

        final Throwable thrown = runFailingTransaction(PostgresTransactionProvider.dslContext(dataSource));

        verifyGetConnectionCalls(dataSource, 1);
        assertThat(thrown).isInstanceOf(DataAccessException.class)
            .hasRootCauseInstanceOf(SQLTransientConnectionException.class);
        assertThat(thrown.getSuppressed()).isEmpty();
    }

    @Test
    void commitsAndReleasesConnection() throws SQLException {
        final Connection connection = mock(Connection.class);
        final DataSource dataSource = dataSourceReturning(connection);

        final int result = PostgresTransactionProvider.dslContext(dataSource)
            .transactionResult(conf -> 42);

        assertThat(result).isEqualTo(42);
        verifyGetConnectionCalls(dataSource, 1);
        verify(connection).commit();
        verify(connection, never()).rollback();
        verify(connection).close();
    }

    @Test
    void rollsBackAndReleasesConnectionWhenBodyFails() throws SQLException {
        final Connection connection = mock(Connection.class);
        final DataSource dataSource = dataSourceReturning(connection);
        final RuntimeException bodyFailure = new RuntimeException("body failed");

        assertThatThrownBy(() -> PostgresTransactionProvider.dslContext(dataSource)
            .transaction(conf -> {
                throw bodyFailure;
            }))
            .isSameAs(bodyFailure);

        verifyGetConnectionCalls(dataSource, 1);
        verify(connection).rollback();
        verify(connection, never()).commit();
        verify(connection).close();
    }

    @Test
    void releasesConnectionWhenBeginFailsAfterAcquiring() throws SQLException {
        final Connection connection = mock(Connection.class);
        when(connection.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("cannot disable auto-commit")).when(connection).setAutoCommit(false);
        final DataSource dataSource = dataSourceReturning(connection);

        assertThatThrownBy(() -> PostgresTransactionProvider.dslContext(dataSource)
            .transaction(conf -> {
            }))
            .isInstanceOf(DataAccessException.class);

        verifyGetConnectionCalls(dataSource, 1);
        verify(connection).rollback();
        verify(connection).close();
    }

    @Test
    void rollsBackAndReleasesConnectionWhenCommitFails() throws SQLException {
        final Connection connection = mock(Connection.class);
        doThrow(new SQLException("commit failed")).when(connection).commit();
        final DataSource dataSource = dataSourceReturning(connection);

        assertThatThrownBy(() -> PostgresTransactionProvider.dslContext(dataSource)
            .transaction(conf -> {
            }))
            .isInstanceOf(DataAccessException.class);

        verifyGetConnectionCalls(dataSource, 1);
        verify(connection).rollback();
        verify(connection).close();
    }

    @Test
    void doesNotAcquireWhenCommitFailsAfterReleasing() throws SQLException {
        final Connection connection = mock(Connection.class);
        when(connection.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("cannot restore auto-commit")).when(connection).setAutoCommit(true);
        final DataSource dataSource = dataSourceReturning(connection);

        assertThatThrownBy(() -> PostgresTransactionProvider.dslContext(dataSource)
            .transaction(conf -> {
            }))
            .isInstanceOf(DataAccessException.class);

        verifyGetConnectionCalls(dataSource, 1);
        verify(connection).commit();
        verify(connection, never()).rollback();
        verify(connection).close();
    }

    @Test
    void hikariPoolThatCannotConnectBlocksForThreeTimeoutsWithDefaultProvider() throws Exception {
        final Measurement measurement = measureAgainstUnresponsiveServer(
            dataSource -> DSL.using(dataSource, SQLDialect.POSTGRES));

        assertThat(measurement.acquireAttempts()).isEqualTo(3);
        assertThat(measurement.elapsedMs()).isGreaterThanOrEqualTo(3 * POOL_TIMEOUT_MS);
    }

    @Test
    void hikariPoolThatCannotConnectBlocksForOneTimeout() throws Exception {
        final Measurement measurement = measureAgainstUnresponsiveServer(
            PostgresTransactionProvider::dslContext);

        assertThat(measurement.acquireAttempts()).isEqualTo(1);
        assertThat(measurement.elapsedMs())
            .isGreaterThanOrEqualTo(POOL_TIMEOUT_MS)
            .isLessThan(3 * POOL_TIMEOUT_MS);
    }

    private static Throwable runFailingTransaction(final DSLContext ctx) {
        final Throwable[] thrown = new Throwable[1];
        assertThatThrownBy(() -> ctx.transactionResult(conf -> 1))
            .satisfies(t -> thrown[0] = t);
        return thrown[0];
    }

    private static DataSource failingDataSource() throws SQLException {
        final DataSource dataSource = mock(DataSource.class);
        when(dataSource.getConnection()).thenThrow(new SQLTransientConnectionException("pool timeout"));
        return dataSource;
    }

    private static DataSource dataSourceReturning(final Connection connection) throws SQLException {
        final DataSource dataSource = mock(DataSource.class);
        when(dataSource.getConnection()).thenReturn(connection);
        return dataSource;
    }

    private static void verifyGetConnectionCalls(final DataSource dataSource, final int times) throws SQLException {
        verify(dataSource, times(times)).getConnection();
    }

    private record Measurement(int acquireAttempts, long elapsedMs) {
    }

    /**
     * Runs one transaction against a HikariCP pool whose server accepts TCP connections and never answers,
     * the way a paused PgBouncer behaves, and measures how long the transaction blocks.
     */
    private static Measurement measureAgainstUnresponsiveServer(final Function<DataSource, DSLContext> contextFactory)
        throws Exception {
        final List<Socket> accepted = new CopyOnWriteArrayList<>();
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            final Thread acceptor = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        accepted.add(server.accept());
                    } catch (final IOException e) {
                        return;
                    }
                }
            }, "unresponsive-pg");
            acceptor.setDaemon(true);
            acceptor.start();

            final HikariConfig config = new HikariConfig();
            config.setPoolName("acquire-failure-test");
            config.setJdbcUrl("jdbc:postgresql://127.0.0.1:" + server.getLocalPort() + "/inkless");
            config.setUsername("inkless");
            config.setPassword("inkless");
            config.setMaximumPoolSize(1);
            config.setConnectionTimeout(POOL_TIMEOUT_MS);
            config.setInitializationFailTimeout(-1);
            config.setAutoCommit(false);
            config.addDataSourceProperty("loginTimeout", "2");
            config.addDataSourceProperty("socketTimeout", "2");

            try (HikariDataSource hikari = new HikariDataSource(config)) {
                final DataSource counting = mock(DataSource.class);
                when(counting.getConnection()).thenAnswer(invocation -> hikari.getConnection());
                final DSLContext ctx = contextFactory.apply(counting);

                final long start = System.nanoTime();
                assertThatThrownBy(() -> ctx.transactionResult(conf -> 1))
                    .isInstanceOf(DataAccessException.class)
                    .hasRootCauseInstanceOf(SQLTransientConnectionException.class);
                final long elapsedMs = (System.nanoTime() - start) / 1_000_000;

                return new Measurement(mockingDetails(counting).getInvocations().size(), elapsedMs);
            }
        } finally {
            for (final Socket socket : accepted) {
                socket.close();
            }
        }
    }
}
