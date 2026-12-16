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

import org.jooq.ConnectionProvider;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.TransactionContext;
import org.jooq.TransactionProvider;
import org.jooq.impl.DSL;
import org.jooq.impl.DataSourceConnectionProvider;
import org.jooq.impl.DefaultConfiguration;
import org.jooq.impl.DefaultTransactionProvider;

import java.sql.Connection;
import java.util.Objects;

import javax.sql.DataSource;

/**
 * Wraps jOOQ's {@link DefaultTransactionProvider} so that a transaction whose {@code begin()} fails to
 * acquire a connection doesn't acquire again while rolling back.
 *
 * <p>When {@code begin()} can't get a connection, {@code DefaultTransactionProvider.rollback()} finds
 * no connection or savepoint and asks the {@link ConnectionProvider} for one, once to roll back and once
 * more to release it. Against a HikariCP pool that can't hand out a connection, each attempt blocks for
 * the full {@code connectionTimeout}, so one failed transaction stalls for three timeouts instead of one.
 * jOOQ 3.19 through 3.21 all behave this way.
 *
 * <p>A transaction that did acquire a connection, and then failed later in {@code begin()}, still goes
 * through the regular rollback so that the connection returns to the pool.
 */
final class AcquireFailureAwareTransactionProvider implements TransactionProvider {
    private static final Object BEGIN_FAILED_BEFORE_ACQUIRE = new Object();

    private final ConnectionProvider connectionProvider;
    private final DefaultTransactionProvider delegate;

    AcquireFailureAwareTransactionProvider(final ConnectionProvider connectionProvider) {
        this.connectionProvider = Objects.requireNonNull(connectionProvider, "connectionProvider cannot be null");
        this.delegate = new DefaultTransactionProvider(connectionProvider);
    }

    /**
     * Returns a PostgreSQL {@link DSLContext} over {@code dataSource} whose transactions use this provider.
     */
    static DSLContext dslContext(final DataSource dataSource) {
        final ConnectionProvider connectionProvider = new DataSourceConnectionProvider(dataSource);
        return DSL.using(new DefaultConfiguration()
            .set(SQLDialect.POSTGRES)
            .set(connectionProvider)
            .set(new AcquireFailureAwareTransactionProvider(connectionProvider)));
    }

    @Override
    public void begin(final TransactionContext ctx) {
        // `DefaultTransactionProvider` keeps its state in the configuration data, so a short-lived
        // instance over the tracking provider behaves like the shared delegate.
        final AcquireTrackingConnectionProvider tracking = new AcquireTrackingConnectionProvider(connectionProvider);
        try {
            new DefaultTransactionProvider(tracking).begin(ctx);
        } catch (final RuntimeException | Error e) {
            if (tracking.acquireFailed) {
                ctx.data(BEGIN_FAILED_BEFORE_ACQUIRE, Boolean.TRUE);
            }
            throw e;
        }
    }

    @Override
    public void commit(final TransactionContext ctx) {
        delegate.commit(ctx);
    }

    @Override
    public void rollback(final TransactionContext ctx) {
        // No connection was acquired, so there is nothing to roll back or release.
        if (ctx.data().remove(BEGIN_FAILED_BEFORE_ACQUIRE) != null) {
            return;
        }
        delegate.rollback(ctx);
    }

    private static final class AcquireTrackingConnectionProvider implements ConnectionProvider {
        private final ConnectionProvider delegate;
        private boolean acquireFailed;

        private AcquireTrackingConnectionProvider(final ConnectionProvider delegate) {
            this.delegate = delegate;
        }

        @Override
        public Connection acquire() {
            try {
                return delegate.acquire();
            } catch (final RuntimeException | Error e) {
                acquireFailed = true;
                throw e;
            }
        }

        @Override
        public void release(final Connection connection) {
            delegate.release(connection);
        }
    }
}
