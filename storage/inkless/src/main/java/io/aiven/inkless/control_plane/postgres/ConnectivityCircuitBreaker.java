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

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import io.aiven.inkless.common.InklessThreadFactory;

/**
 * Tracks the reachability of the database behind one {@link PostgresControlPlane} connection pool.
 *
 * <p>Starts {@code CLOSED}. After {@code failureThreshold} consecutive connectivity or timeout
 * failures on the pool, transitions to {@code OPEN} and evicts idle connections so recovery
 * resolves fresh DNS. While {@code OPEN}, a daemon thread probes the database with
 * {@code SELECT 1} until a probe succeeds. The caller decides what an open circuit means: the
 * standby breaker routes reads to the primary, and the commit breaker refuses new writes.
 *
 * <p>Each {@code CLOSED -> OPEN -> CLOSED} cycle increments a generation counter so slow in-flight
 * calls that started before a recovery can't re-trip the newly closed circuit.
 */
final class ConnectivityCircuitBreaker implements Closeable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ConnectivityCircuitBreaker.class);

    // PostgreSQL server-shutdown and startup SQLStates (`57P01` administrator shutdown, `57P02`
    // crash shutdown, `57P03` startup refusal). Query-level transient codes (`40001`, `40P01`)
    // stay excluded because `JobUtils` retries them and they don't indicate an unreachable database.
    private static final Set<String> DATABASE_UNAVAILABLE_SQL_STATES = Set.of("57P01", "57P02", "57P03");

    private record State(boolean open, int consecutiveFailures, long generation) {
    }

    private final String name;
    private final int failureThreshold;
    private final long probeIntervalMs;
    private final BooleanSupplier probeAction;
    private final Runnable evictConnectionsAction;
    private final ScheduledExecutorService probeScheduler;
    private final Consumer<BooleanSupplier> unregisterOpenGauge;
    private final BooleanSupplier openSupplier;

    private final Object stateLock = new Object();
    private volatile State state = new State(false, 0, 0L);
    private ScheduledFuture<?> probeFuture;
    private boolean closed;

    ConnectivityCircuitBreaker(
        final String name,
        final int failureThreshold,
        final long probeIntervalMs,
        final HikariDataSource dataSource,
        final Consumer<BooleanSupplier> registerOpenGauge,
        final Consumer<BooleanSupplier> unregisterOpenGauge
    ) {
        this(
            name,
            failureThreshold,
            probeIntervalMs,
            () -> probe(name, dataSource),
            () -> softEvictConnections(dataSource),
            createProbeScheduler(name),
            registerOpenGauge,
            unregisterOpenGauge
        );
    }

    // Visible for testing.
    ConnectivityCircuitBreaker(
        final String name,
        final int failureThreshold,
        final long probeIntervalMs,
        final BooleanSupplier probeAction,
        final Runnable evictConnectionsAction,
        final ScheduledExecutorService probeScheduler,
        final Consumer<BooleanSupplier> registerOpenGauge,
        final Consumer<BooleanSupplier> unregisterOpenGauge
    ) {
        this.name = name;
        this.failureThreshold = failureThreshold;
        this.probeIntervalMs = probeIntervalMs;
        this.probeAction = probeAction;
        this.evictConnectionsAction = evictConnectionsAction;
        this.probeScheduler = probeScheduler;
        this.unregisterOpenGauge = unregisterOpenGauge;
        this.openSupplier = this::isOpen;
        registerOpenGauge.accept(this.openSupplier);
    }

    boolean isOpen() {
        return state.open();
    }

    long generation() {
        return state.generation();
    }

    void recordSuccess(final long callGeneration) {
        // Skip `stateLock` on the normal read path when no failures are pending.
        final State snapshot = state;
        if (snapshot.open() || snapshot.consecutiveFailures() == 0 || snapshot.generation() != callGeneration) {
            return;
        }
        synchronized (stateLock) {
            if (!closed && !state.open() && state.generation() == callGeneration && state.consecutiveFailures() > 0) {
                state = new State(false, 0, callGeneration);
            }
        }
    }

    /**
     * Records a connectivity or timeout failure from a call that started at
     * {@code callGeneration}.
     *
     * @return True if this failure tripped the circuit from {@code CLOSED} to {@code OPEN}; false otherwise.
     */
    boolean recordFailure(final long callGeneration, final Throwable cause) {
        final boolean tripped;
        synchronized (stateLock) {
            if (closed || state.open() || state.generation() != callGeneration) {
                return false;
            }
            final int failures = state.consecutiveFailures() + 1;
            if (failures >= failureThreshold) {
                state = new State(true, failures, callGeneration);
                tripped = true;
            } else {
                state = new State(false, failures, callGeneration);
                tripped = false;
            }
        }
        // Run pool eviction outside `stateLock` so HikariCP work doesn't block concurrent callers,
        // then schedule the probe so eviction always completes before the first probe runs.
        if (tripped) {
            LOGGER.warn(
                "The {} circuit breaker tripped open after {} consecutive connectivity or timeout failures; "
                    + "evicting idle connections and probing until the database answers",
                name, failureThreshold, cause);
            try {
                evictConnectionsAction.run();
            } catch (final RuntimeException e) {
                LOGGER.warn("Failed to soft-evict {} pool connections on circuit open", name, e);
            }
            synchronized (stateLock) {
                if (!closed && state.open() && state.generation() == callGeneration) {
                    scheduleProbeLocked();
                }
            }
        }
        return tripped;
    }

    private void scheduleProbeLocked() {
        if (probeFuture != null) {
            probeFuture.cancel(false);
            probeFuture = null;
        }
        try {
            // Use fixed delay instead of fixed rate so slow connection timeouts don't pile up
            // back-to-back probes.
            probeFuture = probeScheduler.scheduleWithFixedDelay(
                this::runProbe,
                probeIntervalMs,
                probeIntervalMs,
                TimeUnit.MILLISECONDS
            );
        } catch (final RejectedExecutionException e) {
            LOGGER.debug("The {} probe scheduler is already shut down", name, e);
        }
    }

    // Visible for testing.
    void runProbe() {
        if (closed || !state.open()) {
            return;
        }
        final boolean healthy;
        try {
            healthy = probeAction.getAsBoolean();
        } catch (final RuntimeException e) {
            LOGGER.debug("The {} health probe failed", name, e);
            return;
        }
        if (!healthy) {
            return;
        }
        final boolean recovered;
        synchronized (stateLock) {
            if (closed || !state.open()) {
                return;
            }
            state = new State(false, 0, state.generation() + 1);
            if (probeFuture != null) {
                probeFuture.cancel(false);
                probeFuture = null;
            }
            recovered = true;
        }
        if (recovered) {
            LOGGER.info("The {} health probe succeeded; closing the circuit breaker", name);
        }
    }

    /**
     * Checks whether any throwable in the cause, JDBC {@code nextException}, or suppressed graph
     * indicates a database connectivity or timeout failure rather than a query or serialization error.
     *
     * @return True if the failure indicates an unreachable or timed-out database; false otherwise.
     */
    static boolean isConnectivityOrTimeoutFailure(final Throwable throwable) {
        return hasConnectivityOrTimeoutCause(throwable, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private static boolean hasConnectivityOrTimeoutCause(final Throwable throwable, final Set<Throwable> seen) {
        if (throwable == null || !seen.add(throwable)) {
            return false;
        }
        if (throwable instanceof SQLTransientConnectionException
            || throwable instanceof SocketTimeoutException
            || throwable instanceof ConnectException
            || throwable instanceof UnknownHostException) {
            return true;
        }
        if (throwable instanceof SQLException sqlException) {
            final String sqlState = sqlException.getSQLState();
            if (sqlState != null
                && (sqlState.startsWith("08") || DATABASE_UNAVAILABLE_SQL_STATES.contains(sqlState))) {
                return true;
            }
            if (hasConnectivityOrTimeoutCause(sqlException.getNextException(), seen)) {
                return true;
            }
        }
        if (hasConnectivityOrTimeoutCause(throwable.getCause(), seen)) {
            return true;
        }
        for (final Throwable suppressed : throwable.getSuppressed()) {
            if (hasConnectivityOrTimeoutCause(suppressed, seen)) {
                return true;
            }
        }
        return false;
    }

    private static boolean probe(final String name, final HikariDataSource dataSource) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
            // `PostgresControlPlane.dataSourceConfig` disables auto-commit, so `SELECT 1` opens a
            // transaction. Commit it before closing so the connection returns to HikariCP clean.
            if (!connection.getAutoCommit()) {
                connection.commit();
            }
            return true;
        } catch (final Exception e) {
            LOGGER.debug("The {} SELECT 1 probe failed", name, e);
            return false;
        }
    }

    private static void softEvictConnections(final HikariDataSource dataSource) {
        final HikariPoolMXBean poolMXBean = dataSource.getHikariPoolMXBean();
        if (poolMXBean != null) {
            poolMXBean.softEvictConnections();
        }
    }

    private static ScheduledExecutorService createProbeScheduler(final String name) {
        final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(
            1,
            new InklessThreadFactory("inkless-pg-" + name + "-probe-", true)
        );
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    @Override
    public void close() {
        synchronized (stateLock) {
            if (closed) {
                return;
            }
            closed = true;
            state = new State(false, 0, state.generation() + 1);
            if (probeFuture != null) {
                probeFuture.cancel(true);
                probeFuture = null;
            }
        }
        probeScheduler.shutdownNow();
        unregisterOpenGauge.accept(openSupplier);
    }
}
