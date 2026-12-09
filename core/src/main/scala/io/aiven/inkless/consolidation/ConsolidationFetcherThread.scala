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

import io.aiven.inkless.consume.ConcatenatedRecords
import kafka.server.{FailedPartitions, KafkaConfig, ReplicaFetcherThread, ReplicaManager}
import org.apache.kafka.server.quota.ReplicaQuota
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RecordBatchTooLargeException
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record.internal.{MemoryRecords, RecordBatch, Records}
import org.apache.kafka.common.requests.FetchResponse
import org.apache.kafka.metadata.{LeaderAndIsr, PartitionRegistration}
import org.apache.kafka.server.LeaderEndPoint
import org.apache.kafka.storage.internals.log.LogAppendInfo

import scala.util.Try

class ConsolidationFetcherThread(name: String,
                                 leader: LeaderEndPoint,
                                 brokerConfig: KafkaConfig,
                                 failedPartitions: FailedPartitions,
                                 replicaMgr: ReplicaManager,
                                 quota: ReplicaQuota,
                                 logPrefix: String,
                                 consolidationMetrics: Option[ConsolidationMetrics] = None) extends ReplicaFetcherThread(name, leader, brokerConfig, failedPartitions, replicaMgr, quota, logPrefix) {

  override def toMemoryRecords(records: Records): MemoryRecords = {
    (records: @unchecked) match {
      case r: ConcatenatedRecords => r.toMemoryRecords
      case _ => super.toMemoryRecords(records)
    }
  }

  override protected def shouldEvictFullySwitchedDisklessPartitions: Boolean = false

  override protected def shouldRecordReplicationBytesIn: Boolean = false

  override def shouldFetchFromLastTieredOffset(topicPartition: TopicPartition, leaderEndOffset: Long, replicaEndOffset: Long): Boolean = false

  // `ConsolidationLocalLag` is the external first-hop lag signal. Keep updating
  // `fetcherLagStats` for `MaxLag`, but don't register the generic `ConsumerLag` JMX gauge.
  override protected def registerFetcherConsumerLagMetrics: Boolean = false

  // Diskless fetch responses use `KAFKA_STORAGE_ERROR` as a retriable data-plane or control-plane
  // error, never a local-disk failure. Logging `partitionError.exception` misreports it as a
  // local-disk `KafkaStorageException` at `ERROR`. Local-disk `KafkaStorageException` thrown during
  // `processPartitionData` or `doTruncate` still hits the catch blocks in `AbstractFetcherThread`
  // and marks the partition failed.
  override protected def logPartitionFetchError(
    topicPartition: TopicPartition,
    fetchOffset: Long,
    partitionError: Errors
  ): Unit = {
    if (partitionError == Errors.KAFKA_STORAGE_ERROR) {
      if (!isRunning) {
        debug(s"Ignoring retriable diskless storage error ($partitionError) for partition $topicPartition " +
          s"at offset $fetchOffset during shutdown")
      } else {
        warn(s"Retriable diskless storage or control-plane error ($partitionError) for partition $topicPartition " +
          s"at offset $fetchOffset; retrying with backoff")
      }
    } else {
      super.logPartitionFetchError(topicPartition, fetchOffset, partitionError)
    }
  }

  override def processPartitionData(
    topicPartition: TopicPartition,
    fetchOffset: Long,
    partitionLeaderEpoch: Int,
    partitionData: FetchData
  ): Option[LogAppendInfo] = {
    maybeRepairBornDisklessEpochCache(topicPartition)
    maybeStampDisklessLeaderEpoch(topicPartition, partitionData)
    val result =
      try {
        super.processPartitionData(topicPartition, fetchOffset, partitionLeaderEpoch, partitionData)
      } catch {
        case e: RecordBatchTooLargeException =>
          // The block holds a batch larger than the follower's segment.bytes (e.g. max.message.bytes lowered
          // below segment.bytes over time, or a coalesced diskless unit). Left as-is this is a hard failure
          // requiring a become-follower/restart to recover. Rethrow as a soft, retriable per-partition error
          // so the fetcher parks the partition at the same offset and retries with backoff; raising
          // segment.bytes then resumes consolidation without operator intervention on the fetcher.
          val segmentSize = Try(replicaMgr.getPartitionOrException(topicPartition)
            .localLogOrException.config.segmentSize).toOption.getOrElse(-1)
          error(s"Consolidation fetch for $topicPartition at offset $fetchOffset produced a block exceeding " +
            s"segment.bytes ($segmentSize); the follower append rejected it. This partition holds a batch " +
            s"larger than segment.bytes. Consolidation is parked and will retry with backoff; raise " +
            s"segment.bytes above the batch size to resume. Underlying: ${e.getMessage}", e)
          consolidationMetrics.foreach(_.recordOversizedBatch(topicPartition))
          throw new ConsolidationSegmentOverflowException(
            s"Consolidation block for $topicPartition exceeds segment.bytes ($segmentSize)", e)
      }

    result.foreach { logAppendInfo =>
      if (logAppendInfo.validBytes > 0) {
        replicaMgr.recordConsolidationFetchBytesIn(logAppendInfo.validBytes.toLong)
      }
    }

    consolidationMetrics.foreach { metrics =>
      val logOpt = Try(replicaMgr.getPartitionOrException(topicPartition).localLogOrException).toOption
      logOpt.foreach { log =>
        val disklessLogEndOffset = partitionData.highWatermark
        val localLogEndOffset = log.logEndOffset
        val remoteLogEndOffset = log.highestOffsetInRemoteStorage()

        val localLag = Math.max(0L, disklessLogEndOffset - localLogEndOffset)
        val lastRecordTimestampMs = result
          .filter(_.validBytes > 0)
          .map(_.maxTimestamp())
          .getOrElse(RecordBatch.NO_TIMESTAMP)
        metrics.updateLocalLag(topicPartition, localLag, lastRecordTimestampMs)
        if (remoteLogEndOffset >= 0) {
          metrics.updateTotalLag(topicPartition, Math.max(0L, disklessLogEndOffset - remoteLogEndOffset))
          metrics.updateDeletableMessages(topicPartition, Math.max(0L, remoteLogEndOffset - log.localLogStartOffset()))
        }
      }
    }

    result
  }

  private def maybeRepairBornDisklessEpochCache(topicPartition: TopicPartition): Unit = {
    if (replicaMgr.classicToDisklessStartOffset(topicPartition) != PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      return
    val log = replicaMgr.getPartitionOrException(topicPartition).localLogOrException
    log.assignEpochStartOffset(LeaderAndIsr.INITIAL_LEADER_EPOCH, log.logStartOffset)
  }

  /**
   * Stamp the captured diskless leader epoch (E_d) onto materialized batches so the local log keeps a
   * monotonic epoch lineage (diskless records are produced with epoch 0, which would otherwise break
   * the LeaderEpochFileCache after a switched partition's higher classic epochs and disable divergence
   * truncation). Born-diskless / not-yet-switched partitions (E_d == NO_DISKLESS_LEADER_EPOCH) are left
   * at epoch 0. Done in place to reuse the append path's single flatten; partitionLeaderEpoch is outside
   * the batch CRC, so no checksum recompute is needed.
   */
  private def maybeStampDisklessLeaderEpoch(topicPartition: TopicPartition, partitionData: FetchData): Unit = {
    val disklessLeaderEpoch = replicaMgr.disklessLeaderEpoch(topicPartition)
    if (disklessLeaderEpoch == PartitionRegistration.NO_DISKLESS_LEADER_EPOCH) {
      return
    }
    FetchResponse.recordsOrFail(partitionData) match {
      case records: ConcatenatedRecords =>
        records.batches().forEach(batch => batch.setPartitionLeaderEpoch(disklessLeaderEpoch))
      case records: MemoryRecords =>
        records.batches().forEach(batch => batch.setPartitionLeaderEpoch(disklessLeaderEpoch))
      case _ =>
    }
  }
}
