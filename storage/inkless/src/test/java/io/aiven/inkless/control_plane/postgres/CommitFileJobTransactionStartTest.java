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

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.utils.MockTime;

import org.jooq.Configuration;
import org.jooq.DSLContext;
import org.jooq.TransactionalCallable;
import org.jooq.exception.DataAccessException;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.control_plane.CommitBatchRequest;
import io.aiven.inkless.control_plane.ControlPlaneException;
import io.aiven.inkless.control_plane.ControlPlaneUnavailableException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers how {@link CommitFileJob} reports a failure depending on whether the commit transaction
 * started. The caller deletes the uploaded object directly only on {@link ControlPlaneUnavailableException},
 * so that type must appear only when commit_file can't have been sent.
 */
class CommitFileJobTransactionStartTest {
    private static final TopicIdPartition TP = new TopicIdPartition(new Uuid(1, 2), 0, "topic");
    private static final List<CommitBatchRequest> REQUESTS = List.of(
        CommitBatchRequest.of(0, TP, 0, 256, 0, 9, 1_000L, TimestampType.CREATE_TIME));

    private final DSLContext jooqCtx = mock(DSLContext.class);

    @Test
    void failureBeforeTheTransactionBodyIsReportedAsUnavailable() {
        final DataAccessException acquisitionFailure = new DataAccessException(
            "Error getting connection from data source",
            new SQLTransientConnectionException("Connection is not available, request timed out"));
        when(jooqCtx.transactionResult(any(TransactionalCallable.class))).thenThrow(acquisitionFailure);

        assertThatThrownBy(() -> job().call())
            .isInstanceOf(ControlPlaneUnavailableException.class)
            .hasMessageContaining("the commit transaction could not start")
            .hasCause(acquisitionFailure);
    }

    @Test
    void failureInsideTheTransactionBodyStaysAnOrdinaryCommitFailure() {
        when(jooqCtx.transactionResult(any(TransactionalCallable.class))).thenAnswer(invocation ->
            invocation.<TransactionalCallable<?>>getArgument(0).run(failingConfiguration(
                new DataAccessException("An I/O error occurred while sending to the backend",
                    new SQLException("I/O error", "08006")))));

        // A connection lost inside the body may or may not have committed, so the caller must
        // still ask isSafeToDeleteFile instead of deleting directly.
        assertThatThrownBy(() -> job().call())
            .isInstanceOf(ControlPlaneException.class)
            .isNotInstanceOf(ControlPlaneUnavailableException.class)
            .hasMessage("Error committing file");
    }

    @Test
    void retryThatFailsBeforeItsBodyIsReportedAsUnavailable() {
        // The first attempt reaches the body and fails with a serialization failure, which
        // guarantees a rollback and is retried. The retry can't start its transaction.
        final AtomicInteger attempts = new AtomicInteger();
        final DataAccessException acquisitionFailure = new DataAccessException(
            "Error getting connection from data source",
            new SQLTransientConnectionException("Connection is not available, request timed out"));
        when(jooqCtx.transactionResult(any(TransactionalCallable.class))).thenAnswer(invocation -> {
            if (attempts.incrementAndGet() == 1) {
                return invocation.<TransactionalCallable<?>>getArgument(0).run(failingConfiguration(
                    new DataAccessException("could not serialize access", new SQLException("conflict", "40001"))));
            }
            throw acquisitionFailure;
        });

        assertThatThrownBy(() -> job().call())
            .isInstanceOf(ControlPlaneUnavailableException.class)
            .hasCause(acquisitionFailure);
        assertThat(attempts).hasValue(2);
    }

    private CommitFileJob job() {
        return new CommitFileJob(new MockTime(), jooqCtx, "object-key", ObjectFormat.WRITE_AHEAD_MULTI_SEGMENT,
            1, 1024L, REQUESTS, true, duration -> { });
    }

    private static Configuration failingConfiguration(final RuntimeException failure) {
        final Configuration configuration = mock(Configuration.class);
        when(configuration.dsl()).thenThrow(failure);
        return configuration;
    }
}
