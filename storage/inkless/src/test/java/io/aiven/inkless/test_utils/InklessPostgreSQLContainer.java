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
package io.aiven.inkless.test_utils;

import org.apache.kafka.test.TestUtils;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import org.flywaydb.core.Flyway;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.TestInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.testcontainers.shaded.org.awaitility.Awaitility.await;

public class InklessPostgreSQLContainer extends PostgreSQLContainer<InklessPostgreSQLContainer> {
    private static final Logger LOGGER = LoggerFactory.getLogger(InklessPostgreSQLContainer.class);
    private static final String TEMPLATE_DB = "inkless_migrated_template";

    private HikariDataSource hikariDataSource;
    private DSLContext jooqCtx;
    private String userDatabaseName;
    private String readyContainerId;
    private String templateContainerId;
    private boolean createdFromTemplate;

    public InklessPostgreSQLContainer(final String dockerImageName) {
        super(dockerImageName);
    }

    public void createDatabase(final TestInfo testInfo) {
        final var dbName = dbNameFromTestInfo(testInfo);
        createDatabase(dbName);
    }

    /**
     * Creates an unmigrated database for tests that apply migrations up to a specific version.
     */
    public void createEmptyDatabase(final TestInfo testInfo) {
        final var dbName = dbNameFromTestInfo(testInfo);
        createEmptyDatabase(dbName);
    }

    private void ensureDatabaseIsReady() {
        final String containerId = getContainerId();
        if (containerId != null && Objects.equals(readyContainerId, containerId)) {
            return;
        }
        // Ensure database is ready
        await()
            .atMost(30, TimeUnit.SECONDS)
            .pollInterval(1, TimeUnit.SECONDS)
            .until(() -> {
                try (Connection conn = DriverManager.getConnection(
                    getJdbcUrl(),
                    PostgreSQLTestContainer.USERNAME,
                    PostgreSQLTestContainer.PASSWORD);
                     Statement stmt = conn.createStatement()) {
                    stmt.execute("SELECT 1");
                    return true;
                } catch (Exception e) {
                    return false;
                }
            });
        readyContainerId = getContainerId();
    }

    private void ensureTemplateDatabase() {
        final String containerId = getContainerId();
        if (containerId != null && Objects.equals(templateContainerId, containerId)) {
            return;
        }
        ensureDatabaseIsReady();
        try (
            final Connection connection = DriverManager.getConnection(
                getJdbcUrl(),
                PostgreSQLTestContainer.USERNAME,
                PostgreSQLTestContainer.PASSWORD);
            final Statement statement = connection.createStatement()
        ) {
            LOGGER.info("Creating and migrating template DB {}", TEMPLATE_DB);
            statement.execute("CREATE DATABASE \"" + TEMPLATE_DB + "\"");
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }

        // Run Flyway once on the template database, then close its pool so Postgres can clone it.
        final HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrlFor(TEMPLATE_DB));
        config.setUsername(PostgreSQLTestContainer.USERNAME);
        config.setPassword(PostgreSQLTestContainer.PASSWORD);
        config.setMaximumPoolSize(2);
        try (final HikariDataSource templateDataSource = new HikariDataSource(config)) {
            Flyway.configure().dataSource(templateDataSource).load().migrate();
        }

        try (
            final Connection connection = DriverManager.getConnection(
                getJdbcUrl(),
                PostgreSQLTestContainer.USERNAME,
                PostgreSQLTestContainer.PASSWORD);
            final Statement statement = connection.createStatement()
        ) {
            statement.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    + "WHERE datname = '" + TEMPLATE_DB + "' AND pid <> pg_backend_pid()");
            statement.execute(
                "ALTER DATABASE \"" + TEMPLATE_DB + "\" WITH IS_TEMPLATE true ALLOW_CONNECTIONS false");
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }
        templateContainerId = getContainerId();
    }

    // synchronized to not give PG a reason to complain about too many simultaneous connections.
    public synchronized void createDatabase(final String databaseName) {
        ensureTemplateDatabase();
        userDatabaseName = databaseName;
        createdFromTemplate = true;
        try (
            final Connection connection = DriverManager.getConnection(
                getJdbcUrl(),
                PostgreSQLTestContainer.USERNAME,
                PostgreSQLTestContainer.PASSWORD);
            final Statement statement = connection.createStatement()
        ) {
            LOGGER.info("Creating DB {} from template {}", databaseName, TEMPLATE_DB);
            statement.execute(
                "CREATE DATABASE \"" + databaseName + "\" TEMPLATE \"" + TEMPLATE_DB + "\"");
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }
    }

    // synchronized to not give PG a reason to complain about too many simultaneous connections.
    public synchronized void createEmptyDatabase(final String databaseName) {
        ensureDatabaseIsReady();
        userDatabaseName = databaseName;
        createdFromTemplate = false;
        try (
            final Connection connection = DriverManager.getConnection(
                getJdbcUrl(),
                PostgreSQLTestContainer.USERNAME,
                PostgreSQLTestContainer.PASSWORD);
            final Statement statement = connection.createStatement()
        ) {
            LOGGER.info("Creating empty DB {}", databaseName);
            statement.execute("CREATE DATABASE \"" + databaseName + "\"");
        } catch (final SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public void migrate() {
        migrate(null);
    }

    /**
     * Applies migrations up to and including {@code targetVersion} (a Flyway version such as {@code "28"}),
     * or all of them when {@code null}. Lets a benchmark measure the same workload against schema variants.
     */
    public void migrate(final String targetVersion) {
        setupConnectionPool();
        if (targetVersion == null && createdFromTemplate) {
            return;
        }
        if (targetVersion != null && createdFromTemplate) {
            throw new IllegalStateException(
                "Cannot migrate to targetVersion " + targetVersion
                    + " on a database cloned from the migrated template; call createEmptyDatabase() first");
        }
        final var configuration = Flyway.configure().dataSource(getDataSource());
        if (targetVersion != null) {
            configuration.target(targetVersion);
        }
        configuration.load().migrate();
    }

    private void setupConnectionPool() {
        if (hikariDataSource != null) {
            hikariDataSource.close();
        }
        final HikariConfig config = new HikariConfig();
        config.setJdbcUrl(getUserJdbcUrl());
        config.setUsername(PostgreSQLTestContainer.USERNAME);
        config.setPassword(PostgreSQLTestContainer.PASSWORD);
        config.setAutoCommit(false);
        hikariDataSource = new HikariDataSource(config);
        jooqCtx = DSL.using(hikariDataSource, SQLDialect.POSTGRES);
    }

    private static String dbNameFromTestInfo(final TestInfo testInfo) {
        String dbName = testInfo.getDisplayName()
            .toLowerCase()
            .replace(" ", "")
            .replace("\"", "")
            .replace(",", "_")
            .replace(".", "_")
            .replace("=", "_")
            .replace("-", "_")
            .replace("(", "")
            .replace(")", "")
            .replace("[", "")
            .replace("]", "");
        dbName = dbName.substring(0, Math.min(40, dbName.length()));
        dbName = "d" + dbName;  // handle preceding digits
        dbName += "_" + TestUtils.randomString(20);
        return dbName.toLowerCase();
    }

    public DSLContext getJooqCtx() {
        return jooqCtx;
    }

    public HikariDataSource getDataSource() {
        return hikariDataSource;
    }

    public void tearDown() {
        if (hikariDataSource != null) {
            hikariDataSource.close();
        }
    }

    public String getUserJdbcUrl() {
        return jdbcUrlFor(userDatabaseName);
    }

    private String jdbcUrlFor(final String databaseName) {
        String additionalUrlParams = constructUrlParameters("?", "&");
        return (
            "jdbc:postgresql://" +
                getHost() +
                ":" +
                getMappedPort(POSTGRESQL_PORT) +
                "/" +
                databaseName +
                additionalUrlParams
        );
    }
}
