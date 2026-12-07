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
package io.aiven.inkless.control_plane;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.slf4j.Logger;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;


class InMemoryControlPlaneTest extends AbstractControlPlaneTest {
    @Override
    protected ControlPlaneAndConfigs createControlPlane(final TestInfo testInfo) {
        return new ControlPlaneAndConfigs(new InMemoryControlPlane(time), BASE_CONFIG);
    }

    @Override
    protected void tearDownControlPlane() {
        // no-op
    }

    @Test
    void warnsOnlyOnceForARetriedUnknownPartition() {
        final Logger logger = mock(Logger.class);
        final ControlPlane restartedControlPlane = new InMemoryControlPlane(time, logger);
        final TopicIdPartition lost = new TopicIdPartition(Uuid.randomUuid(), 0, "lost-after-restart");
        final TopicIdPartition otherLost = new TopicIdPartition(Uuid.randomUuid(), 0, "also-lost");

        for (int i = 0; i < 3; i++) {
            assertThat(restartedControlPlane.findBatches(List.of(new FindBatchRequest(lost, 0, Integer.MAX_VALUE)),
                Integer.MAX_VALUE, 0))
                .extracting(FindBatchResponse::errors)
                .containsExactly(Errors.UNKNOWN_TOPIC_OR_PARTITION);
        }
        // The other request paths share the same record, so they don't warn again for this partition.
        restartedControlPlane.listOffsets(List.of(new ListOffsetsRequest(lost, 0)));
        restartedControlPlane.findBatches(List.of(new FindBatchRequest(otherLost, 0, Integer.MAX_VALUE)), Integer.MAX_VALUE, 0);

        verify(logger).warn(contains("broker restart"), eq(lost));
        verify(logger).warn(contains("broker restart"), eq(otherLost));
        verify(logger, times(3)).debug(anyString(), eq(lost));
        verifyNoMoreInteractions(logger);
    }
}
