/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.server

import io.aiven.inkless.delete.CrossTierLogStartReporter
import io.aiven.inkless.delete.CrossTierLogStartReporter.CrossTierLogStartReportException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.storage.internals.log.UnifiedLog
import org.junit.jupiter.api.Assertions.{assertSame, assertThrows}
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.anyLong
import org.mockito.Mockito.{doThrow, inOrder, mock, never, verify}

import java.util.Optional

class InklessBrokerServerRemoteLogStartOffsetTest {

  private val tp = new TopicPartition("topic", 0)
  private val reporter: CrossTierLogStartReporter = mock(classOf[CrossTierLogStartReporter])
  private val log: UnifiedLog = mock(classOf[UnifiedLog])
  private val getLog: TopicPartition => Optional[UnifiedLog] = _ => Optional.of(log)

  @Test
  def reportsToTheControlPlaneBeforeUpdatingTheLocalLogStart(): Unit = {
    BrokerServer.updateRemoteLogStartOffset(Some(reporter), getLog, tp, 50L)

    val order = inOrder(reporter, log)
    order.verify(reporter).report(tp, 50L)
    order.verify(log).updateLogStartOffsetFromRemoteTier(50L)
  }

  @Test
  def failedReportLeavesTheLocalLogStartUntouched(): Unit = {
    val failure = new CrossTierLogStartReportException("down", null)
    doThrow(failure).when(reporter).report(tp, 50L)

    val thrown = assertThrows(classOf[CrossTierLogStartReportException],
      () => BrokerServer.updateRemoteLogStartOffset(Some(reporter), getLog, tp, 50L))

    assertSame(failure, thrown)
    verify(log, never()).updateLogStartOffsetFromRemoteTier(anyLong())
  }

  @Test
  def withoutInklessUpdatesOnlyTheLocalLogStart(): Unit = {
    BrokerServer.updateRemoteLogStartOffset(None, getLog, tp, 50L)

    verify(log).updateLogStartOffsetFromRemoteTier(50L)
  }
}
