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

import io.aiven.inkless.TimeUtils
import io.aiven.inkless.control_plane.{ControlPlane, ControlPlaneUnavailableException, PruneDisklessLogsError, PruneDisklessLogsRequest}
import io.aiven.inkless.delete.ConsolidatedDisklessLogPrunerMetrics
import kafka.cluster.Partition
import kafka.server.ReplicaManager
import kafka.server.metadata.InklessMetadataView
import kafka.utils.Logging
import org.apache.kafka.common.TopicIdPartition
import org.apache.kafka.common.utils.Time
import org.apache.kafka.metadata.PartitionRegistration

import java.time.Duration
import java.util.Random
import scala.jdk.CollectionConverters.{CollectionHasAsScala, SeqHasAsJava}

class ConsolidatedDisklessLogPruner(replicaManager: ReplicaManager,
                                    inklessMetadataView: InklessMetadataView,
                                    controlPlane: ControlPlane,
                                    maxBatchesPerRequest: Int,
                                    metrics: ConsolidatedDisklessLogPrunerMetrics,
                                    pruneScheduler: ConsolidationPruneScheduler) extends Runnable with Logging {

  def this(replicaManager: ReplicaManager,
           inklessMetadataView: InklessMetadataView,
           controlPlane: ControlPlane,
           maxBatchesPerRequest: Int,
           metrics: ConsolidatedDisklessLogPrunerMetrics,
           time: Time,
           pruneInterval: Duration) = this(
    replicaManager,
    inklessMetadataView,
    controlPlane,
    maxBatchesPerRequest,
    metrics,
    new ConsolidationPruneScheduler(
      time,
      inklessMetadataView,
      replicaManager.config.brokerId,
      pruneInterval,
      new Random()
    )
  )

  override def run(): Unit = {
    try {
      prune()
    } catch {
      case e: ControlPlaneUnavailableException =>
        // `ReplicaManager.runIfControlPlaneAvailable` catches this exception and skips the tick.
        throw e
      case e: Exception =>
        metrics.recordConsolidationPruneFinishedWithError()
        throw e
    }
  }

  private def prune(): Unit = {
    val readyPartitions = pruneScheduler.getReadyPartitions()
    if (readyPartitions.isEmpty) {
      return
    }
    val start = TimeUtils.durationMeasurementNow(Time.SYSTEM)
    // Read the classic-to-diskless start offset once per partition and thread it through, so the
    // eligibility check and the per-partition prune decision always see the same value (no TOCTOU
    // between dropping SWITCH_PENDING and computing the safe prune offset).
    // The pruner skips a partition in phase 1 of the switch too. Once the leader uploads the classic prefix,
    // the prune at the seal makes the control plane store the remote log start, and remote retention waits
    // for that value. If the controller commits phase 2 late, retention then moves the log start of the
    // leader, while the followers stopped fetching at the seal and keep serving the prefix from their local
    // logs.
    val eligiblePartitionsWithSeal = readyPartitions.asScala
      .map(tip => (tip, inklessMetadataView.getClassicToDisklessStartOffset(tip.topicPartition)))
      .filter { case (tip, seal) =>
        seal != PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING &&
          !inklessMetadataView.isClassicPrefixOnlyOnLocalDisks(tip.topic, tip.partition)
      }
      .flatMap { case (tip, seal) =>
        // Only the partition leader uploads remote segments via RemoteLogManager. Re-check online
        // leadership here in case leadership moved away between scheduling and execution.
        replicaManager.onlinePartition(tip.topicPartition)
          .filter(_.isLeader)
          .map(partition => (partition, seal))
      }
    val requests = eligiblePartitionsWithSeal
      .flatMap { case (partition, seal) =>
        partition.topicId.flatMap { topicId =>
          partition.log.flatMap { log =>
            val highestRemoteOffset = log.highestOffsetInRemoteStorage
            if (highestRemoteOffset < 0) {
              None
            } else {
              safePruneOffset(partition, seal, highestRemoteOffset).map { safeHighestRemoteOffset =>
                val topicIdPartition = new TopicIdPartition(topicId, partition.topicPartition)
                new PruneDisklessLogsRequest(topicIdPartition, safeHighestRemoteOffset)
              }
            }
          }
        }
      }.toSeq.asJava
    // Skip histogram recording on idle ticks so 500 ms scheduling doesn't dilute ConsolidationPruneTotalTime.
    if (requests.isEmpty) {
      return
    }
    var totalBatchesDeleted = 0L
    var totalBytesDeleted = 0L
    controlPlane.pruneDisklessLogs(requests, maxBatchesPerRequest).asScala.foreach { pruneDisklessLogsResponse =>
      if (pruneDisklessLogsResponse.error != PruneDisklessLogsError.NONE) {
        logger.warn("Prune diskless logs did not apply for {} (control plane reported {})",
          pruneDisklessLogsResponse.topicIdPartition,
          pruneDisklessLogsResponse.error)
      } else {
        totalBatchesDeleted += pruneDisklessLogsResponse.batchesDeleted
        totalBytesDeleted += pruneDisklessLogsResponse.bytesDeleted
        if (maxBatchesPerRequest > 0 && pruneDisklessLogsResponse.batchesDeleted >= maxBatchesPerRequest) {
          pruneScheduler.rescheduleImmediately(pruneDisklessLogsResponse.topicIdPartition)
        }
        replicaManager.onlinePartition(pruneDisklessLogsResponse.topicIdPartition.topicPartition) match {
          case Some(partition) =>
            val newDisklessLogStart = pruneDisklessLogsResponse.disklessLogStartOffset
            partition.maybeAdvanceConsolidationPruneFloor(newDisklessLogStart)
          case None =>
            logger.warn("Couldn't update diskless start offset for {} because the partition is no longer online",
              pruneDisklessLogsResponse.topicIdPartition.topicPartition)
        }
      }
    }
    metrics.recordConsolidationPruneFinishedSuccessfully(
      Duration.between(start, TimeUtils.durationMeasurementNow(Time.SYSTEM)).toMillis,
      totalBatchesDeleted,
      totalBytesDeleted
    )
  }

  private def safePruneOffset(partition: Partition, seal: Long, highestRemoteOffset: Long): Option[Long] = {
    seal match {
      case PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET =>
        Some(highestRemoteOffset)
      case classicToDisklessStartOffset if classicToDisklessStartOffset >= 0 =>
        partition.getSafeConsolidatedDisklessPruneOffset(highestRemoteOffset).orElse {
          // The classic prefix ends immediately before the seal. A prune at this boundary removes no
          // diskless batches, but lets the control plane complete the cross-tier start handoff.
          Option.when(highestRemoteOffset == classicToDisklessStartOffset - 1)(highestRemoteOffset)
        }
      case unexpected =>
        logger.warn("Skipping pruning for {} due to unexpected classic-to-diskless start offset {}",
          partition.topicPartition,
          unexpected)
        None
    }
  }
}
