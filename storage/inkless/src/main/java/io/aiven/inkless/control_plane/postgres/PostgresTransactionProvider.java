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

import javax.sql.DataSource;

/**
 * Wraps jOOQ's {@link DefaultTransactionProvider} so that a rollback with no connection bound to the
 * transaction doesn't acquire one from the pool.
 *
 * <p>When {@code begin()} can't get a connection, {@code DefaultTransactionProvider.rollback()} finds
 * no connection or savepoint and asks the {@link ConnectionProvider} for one, once to roll back and once
 * more to release it. Against a HikariCP pool that can't hand out a connection, each attempt blocks for
 * the full {@code connectionTimeout}, so one failed control-plane job stalls for three timeouts instead
 * of one. The same happens when {@code commit()} releases its connection and then fails, because jOOQ
 * still calls {@code rollback()}. jOOQ 3.19 through 3.21 all behave this way.
 *
 * <p>If a jOOQ upgrade fixes this upstream, drop this class and go back to {@code DSL.using(dataSource,
 * SQLDialect.POSTGRES)}. {@code PostgresTransactionProviderTest} fails on such an upgrade.
 */
final class PostgresTransactionProvider implements TransactionProvider {
    private final ConnectionProvider connectionProvider;
    private final DefaultTransactionProvider delegate;

    private PostgresTransactionProvider(final ConnectionProvider connectionProvider) {
        this.connectionProvider = connectionProvider;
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
            .set(new PostgresTransactionProvider(connectionProvider)));
    }

    @Override
    public void begin(final TransactionContext ctx) {
        delegate.begin(ctx);
    }

    @Override
    public void commit(final TransactionContext ctx) {
        delegate.commit(ctx);
    }

    @Override
    public void rollback(final TransactionContext ctx) {
        // `DefaultConfiguration.connectionProvider()` returns the transaction's own provider only while
        // `DefaultTransactionProvider` holds a connection. When it still returns the pool provider, there is
        // no connection to roll back or release.
        if (ctx.configuration().connectionProvider() == connectionProvider) {
            return;
        }
        delegate.rollback(ctx);
    }
}
