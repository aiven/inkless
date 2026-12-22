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

package io.aiven.inkless.consolidation

import io.aiven.inkless.control_plane.{ControlPlane, ControlPlaneUnavailableException, PruneDisklessLogsError, PruneDisklessLogsResponse}
import io.aiven.inkless.control_plane.PruneDisklessLogsRequest
import io.aiven.inkless.delete.ConsolidatedDisklessLogPrunerMetrics
import kafka.cluster.Partition
import kafka.server.{KafkaConfig, ReplicaManager}
import kafka.server.metadata.InklessMetadataView
import org.apache.kafka.common.utils.MockTime
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.metadata.PartitionRegistration
import org.apache.kafka.storage.internals.log.UnifiedLog
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.ArgumentMatchers.anyLong
import org.mockito.Mockito._

import java.time.Duration
import java.util
import java.util.Random
import java.util.random.RandomGenerator

class ConsolidatedDisklessLogPrunerTest {

  private val brokerId = 1
  private val topicPartition = new TopicPartition("pruner-topic", 3)
  private val topicId = Uuid.randomUuid()
  private val tip = new TopicIdPartition(topicId, topicPartition)
  private val secondTopicPartition = new TopicPartition("second-pruner-topic", 4)
  private val secondTopicId = Uuid.randomUuid()
  private val secondTip = new TopicIdPartition(secondTopicId, secondTopicPartition)

  private val defaultMaxBatchesPerRequest = 2000

  private def mockReplicaManager(): ReplicaManager = {
    val rm = mock(classOf[ReplicaManager])
    val cfg = mock(classOf[KafkaConfig])
    when(cfg.brokerId).thenReturn(brokerId)
    when(rm.config).thenReturn(cfg)
    rm
  }

  private def newPruner(
    replicaManager: ReplicaManager,
    metadataView: InklessMetadataView,
    controlPlane: ControlPlane,
    maxBatchesPerRequest: Int = defaultMaxBatchesPerRequest,
    metrics: ConsolidatedDisklessLogPrunerMetrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])
  ): ConsolidatedDisklessLogPruner =
    new ConsolidatedDisklessLogPruner(
      replicaManager,
      metadataView,
      controlPlane,
      maxBatchesPerRequest,
      metrics,
      new ConsolidationPruneScheduler(
        new MockTime(1L, 0L, 0L),
        metadataView,
        brokerId,
        Duration.ofMillis(1L),
        new Random(0L)
      )
    )

  private def readyPartition(
    highestRemote: Long,
    safePruneOffset: Option[Long] = None,
    isLeader: Boolean = true
  ): Partition = readyPartitionFor(topicPartition, topicId, highestRemote, safePruneOffset, isLeader)

  private def readyPartitionFor(
    partitionTopic: TopicPartition,
    partitionTopicId: Uuid,
    highestRemote: Long,
    safePruneOffset: Option[Long],
    isLeader: Boolean = true
  ): Partition = {
    val partition = mock(classOf[Partition])
    val unifiedLog = mock(classOf[UnifiedLog])
    when(partition.isLeader).thenReturn(isLeader)
    when(partition.topicPartition).thenReturn(partitionTopic)
    when(partition.topicId).thenReturn(Some(partitionTopicId))
    when(partition.log).thenReturn(Some(unifiedLog))
    when(unifiedLog.highestOffsetInRemoteStorage()).thenReturn(highestRemote)
    if (highestRemote >= 0) {
      when(partition.getSafeConsolidatedDisklessPruneOffset(highestRemote)).thenReturn(safePruneOffset)
    }
    partition
  }

  @Test
  def testRunBuildsPruneRequestWhenTopicIdLogAndRemoteOffsetPresent(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    val partition = readyPartition(50L, Some(50L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    var captured: util.List[PruneDisklessLogsRequest] = null
    when(cp.pruneDisklessLogs(any(), anyInt())).thenAnswer(invocation => {
      captured = invocation.getArgument(0)
      util.Collections.emptyList()
    })

    newPruner(rm, view, cp).run()

    assertNotNull(captured)
    assertEquals(1, captured.size())
    assertEquals(50L, captured.get(0).highestRemoteOffset())
    assertEquals(topicId, captured.get(0).topicIdPartition.topicId)
    assertEquals(topicPartition.partition, captured.get(0).topicIdPartition.partition)
  }

  @Test
  def testRunSkipsFollowerReplicaEvenIfScheduled(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    val follower = readyPartition(50L, isLeader = false)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(follower))

    newPruner(rm, view, cp, metrics = metrics).run()

    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics, never()).recordConsolidationPruneFinishedWithError()
  }

  @Test
  def testRunSkipsOfflineOrNonLocalPartitionWithoutError(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    when(rm.onlinePartition(topicPartition)).thenReturn(None)

    newPruner(rm, view, cp, metrics = metrics).run()

    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics, never()).recordConsolidationPruneFinishedWithError()
  }

  @Test
  def testRunPassesConstructedCapToControlPlane(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    val partition = readyPartition(50L, Some(50L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    var capturedCap = -1
    when(cp.pruneDisklessLogs(any(), anyInt())).thenAnswer(invocation => {
      capturedCap = invocation.getArgument[Int](1)
      util.Collections.emptyList()
    })

    newPruner(rm, view, cp, maxBatchesPerRequest = 37).run()

    assertEquals(37, capturedCap)
  }

  @Test
  def testRunAccumulatesMetricsAcrossPartitionsAndSuccessfulRuns(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])
    var recordedTotals = Seq.empty[(Long, Long)]

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip, secondTip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    when(view.getClassicToDisklessStartOffset(secondTopicPartition)).thenReturn(100L)
    val partition = readyPartition(50L, Some(50L))
    val secondPartition = readyPartitionFor(secondTopicPartition, secondTopicId, 50L, Some(50L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))
    when(rm.onlinePartition(secondTopicPartition)).thenReturn(Some(secondPartition))

    when(cp.pruneDisklessLogs(any(), anyInt())).thenReturn(
      util.List.of(
        new PruneDisklessLogsResponse(tip, 88L, 2, 30L, PruneDisklessLogsError.NONE),
        new PruneDisklessLogsResponse(secondTip, 89L, 3, 40L, PruneDisklessLogsError.NONE)
      )
    )
    doAnswer(invocation => {
      recordedTotals :+= (
        invocation.getArgument[Long](1),
        invocation.getArgument[Long](2)
      )
      null
    }).when(metrics).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())

    val pruner = newPruner(rm, view, cp, metrics = metrics)
    pruner.run()
    pruner.run()

    verify(metrics, times(2)).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics, never()).recordConsolidationPruneFinishedWithError()
    assertEquals(Seq((5L, 70L), (5L, 70L)), recordedTotals)
  }

  @Test
  def testRunSkipsMetricsWhenNoPartitionsAreEligible(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Collections.emptySet())

    newPruner(rm, view, cp, metrics = metrics).run()

    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics, never()).recordConsolidationPruneFinishedWithError()
  }

  @Test
  def testRunRecordsNoMetricsWhenACompletedPartitionIsFollowedByAnError(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip, secondTip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    when(view.getClassicToDisklessStartOffset(secondTopicPartition)).thenReturn(100L)
    val partition = readyPartition(50L, Some(50L))
    val secondPartition = readyPartitionFor(secondTopicPartition, secondTopicId, 50L, Some(50L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))
    when(rm.onlinePartition(secondTopicPartition)).thenReturn(Some(secondPartition))
    doThrow(new RuntimeException("partition update failed"))
      .when(secondPartition)
      .maybeAdvanceConsolidationPruneFloor(89L)
    when(cp.pruneDisklessLogs(any(), anyInt())).thenReturn(
      util.List.of(
        new PruneDisklessLogsResponse(tip, 88L, 2, 30L, PruneDisklessLogsError.NONE),
        new PruneDisklessLogsResponse(secondTip, 89L, 3, 40L, PruneDisklessLogsError.NONE)
      )
    )

    assertThrows(classOf[RuntimeException], () => newPruner(rm, view, cp, metrics = metrics).run())

    verify(partition).maybeAdvanceConsolidationPruneFloor(88L)
    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics).recordConsolidationPruneFinishedWithError()
  }

  @Test
  def testRunAdvancesNoFloorAndRecordsNoMetricsWhenControlPlaneThrows(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip, secondTip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    when(view.getClassicToDisklessStartOffset(secondTopicPartition)).thenReturn(100L)
    val partition = readyPartition(50L, Some(50L))
    val secondPartition = readyPartitionFor(secondTopicPartition, secondTopicId, 50L, Some(50L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))
    when(rm.onlinePartition(secondTopicPartition)).thenReturn(Some(secondPartition))
    when(cp.pruneDisklessLogs(any(), anyInt())).thenThrow(new RuntimeException("second partition failed"))

    assertThrows(classOf[RuntimeException], () => newPruner(rm, view, cp, metrics = metrics).run())

    verify(partition, never()).maybeAdvanceConsolidationPruneFloor(anyLong())
    verify(secondPartition, never()).maybeAdvanceConsolidationPruneFloor(anyLong())
    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
    verify(metrics).recordConsolidationPruneFinishedWithError()
  }

  @Test
  def testRunBuildsPruneRequestForBornConsolidatedPartitionWithoutSafeFloor(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    val partition = readyPartition(50L)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    var captured: util.List[PruneDisklessLogsRequest] = null
    when(cp.pruneDisklessLogs(any(), anyInt())).thenAnswer(invocation => {
      captured = invocation.getArgument(0)
      util.Collections.emptyList()
    })

    newPruner(rm, view, cp).run()

    assertNotNull(captured)
    assertEquals(1, captured.size())
    assertEquals(50L, captured.get(0).highestRemoteOffset())
    verify(partition, never()).getSafeConsolidatedDisklessPruneOffset(anyLong())
  }

  @Test
  def testRunOmitsSwitchedPartitionWhenSafeFloorNotReached(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    val partition = readyPartition(50L)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    newPruner(rm, view, cp).run()

    verify(partition).getSafeConsolidatedDisklessPruneOffset(50L)
    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
  }

  @Test
  def testRunBootstrapsSwitchedPartitionWhenRemotePrefixEndsBeforeSeal(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    val partition = readyPartition(99L)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    var captured: util.List[PruneDisklessLogsRequest] = null
    when(cp.pruneDisklessLogs(any(), anyInt())).thenAnswer(invocation => {
      captured = invocation.getArgument(0)
      util.Collections.emptyList()
    })

    newPruner(rm, view, cp).run()

    assertNotNull(captured)
    assertEquals(1, captured.size())
    assertEquals(99L, captured.get(0).highestRemoteOffset())
  }

  // The same state as the bootstrap, before the controller commits phase 2 of the switch.
  @Test
  def testRunOmitsSwitchedPartitionInPhaseOneWhenRemotePrefixEndsBeforeSeal(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
    when(view.isClassicPrefixOnlyOnLocalDisks(topicPartition.topic, topicPartition.partition)).thenReturn(true)
    val partition = readyPartition(99L)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    newPruner(rm, view, cp).run()

    verify(rm, never()).onlinePartition(topicPartition)
    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
  }

  @Test
  def testRunOmitsPruneWhenHighestOffsetInRemoteStorageNegative(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = readyPartition(-1L)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    newPruner(rm, view, cp).run()

    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
  }

  @Test
  def testRunOmitsPruneWhenClassicToDisklessSwitchIsPending(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

    newPruner(rm, view, cp).run()

    verify(rm, never()).onlinePartition(topicPartition)
    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
  }

  @Test
  def testRunOmitsPruneWhenTopicIdMissing(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = mock(classOf[Partition])
    when(partition.isLeader).thenReturn(true)
    when(partition.topicId).thenReturn(None)
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    newPruner(rm, view, cp).run()

    verify(cp, never()).pruneDisklessLogs(any(), anyInt())
  }

  @Test
  def testRunDoesNotSetDisklessStartWhenPruneReportsUnknownTopic(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = readyPartition(10L, Some(10L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    val responseTip = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    when(cp.pruneDisklessLogs(any(), anyInt())).thenReturn(
      util.List.of(new PruneDisklessLogsResponse(
        responseTip, -1, -1, -1, PruneDisklessLogsError.UNKNOWN_TOPIC_OR_PARTITION))
    )

    newPruner(rm, view, cp).run()

    verify(partition, never()).maybeAdvanceConsolidationPruneFloor(anyLong())
  }

  @Test
  def testRunUpdatesDisklessStartWhenTopicNameResolved(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = readyPartition(10L, Some(10L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    val responseTip = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    when(cp.pruneDisklessLogs(any(), anyInt())).thenReturn(
      util.List.of(new PruneDisklessLogsResponse(responseTip, 88L, 0, 0, PruneDisklessLogsError.NONE))
    )

    newPruner(rm, view, cp).run()

    verify(partition).maybeAdvanceConsolidationPruneFloor(88L)
  }

  @Test
  def testRunDoesNotUpdatePartitionWhenPartitionOfflineAfterPrune(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = readyPartition(10L, Some(10L))
    when(rm.onlinePartition(topicPartition))
      .thenReturn(Some(partition))
      .thenReturn(None)

    val responseTip = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    when(cp.pruneDisklessLogs(any(), anyInt())).thenReturn(
      util.List.of(new PruneDisklessLogsResponse(responseTip, 88L, 0, 0, PruneDisklessLogsError.NONE))
    )

    newPruner(rm, view, cp).run()

    verify(partition, never()).maybeAdvanceConsolidationPruneFloor(anyLong())
  }

  @Test
  def testRunPropagatesControlPlaneUnavailableException(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    val partition = readyPartition(10L, Some(10L))
    val metrics = mock(classOf[ConsolidatedDisklessLogPrunerMetrics])
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))
    when(cp.pruneDisklessLogs(any(), anyInt()))
      .thenThrow(new ControlPlaneUnavailableException("No diskless control plane is configured"))

    // The caller (ReplicaManager.runIfControlPlaneAvailable) is the one place that turns this into a quiet skip.
    assertThrows(classOf[ControlPlaneUnavailableException], () => newPruner(rm, view, cp, metrics = metrics).run())

    verify(metrics, never()).recordConsolidationPruneFinishedWithError()
    verify(metrics, never()).recordConsolidationPruneFinishedSuccessfully(anyLong(), anyLong(), anyLong())
  }

  @Test
  def testRunReschedulesImmediatelyWhenBatchCapIsReached(): Unit = {
    val rm = mockReplicaManager()
    val view = mock(classOf[InklessMetadataView])
    val cp = mock(classOf[ControlPlane])
    val time = new MockTime()

    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(tip))
    when(view.getClassicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    val partition = readyPartition(500L, Some(500L))
    when(rm.onlinePartition(topicPartition)).thenReturn(Some(partition))

    val responseTip = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    // First call hits the batch cap (backlog remains). Second call deletes fewer batches (caught up).
    when(cp.pruneDisklessLogs(any(), anyInt()))
      .thenReturn(util.List.of(new PruneDisklessLogsResponse(responseTip, 200L, defaultMaxBatchesPerRequest, 1024L, PruneDisklessLogsError.NONE)))
      .thenReturn(util.List.of(new PruneDisklessLogsResponse(responseTip, 500L, 10, 128L, PruneDisklessLogsError.NONE)))

    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofSeconds(60L), new RandomGenerator {
        override def nextLong(): Long = 0L
        override def nextLong(bound: Long): Long = 0L
      })
    val pruner = new ConsolidatedDisklessLogPruner(
      rm, view, cp, defaultMaxBatchesPerRequest, mock(classOf[ConsolidatedDisklessLogPrunerMetrics]), scheduler)

    // Tick 1: due immediately, hits batch cap -> reschedules for next tick.
    pruner.run()
    // Tick 2 (+500 ms): runs again immediately to drain remaining backlog.
    time.sleep(500L)
    pruner.run()
    // Tick 3 (+500 ms): caught up -> waits for steady-state interval.
    time.sleep(500L)
    pruner.run()

    verify(cp, times(2)).pruneDisklessLogs(any(), anyInt())
  }
}
