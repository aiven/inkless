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

import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.record.internal.RecordBatch
import org.apache.kafka.common.utils.Time
import org.apache.kafka.server.metrics.KafkaMetricsGroup

import java.io.Closeable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/**
 * Tracks consolidation pipeline lag per partition and aggregated at broker level.
 * All lag values are in offsets (messages).
 *
 * Pipeline: Diskless WAL → Local Log → Remote/Tiered Storage
 *
 * - ConsolidationLocalLag: disklessLEO - localLogEndOffset (first hop: diskless → local)
 * - ConsolidationTotalLag: disklessLEO - remoteLogEndOffset (full pipeline: diskless → remote).
 *   Only updated when remote storage is active (highestOffsetInRemoteStorage ≥ 0); stays at 0 otherwise.
 * - ConsolidationDeletableMessages: messages already in remote storage eligible for WAL pruning
 * - ConsolidationOversizedBatch: count of consolidation append attempts rejected because the block held a
 *   batch larger than the partition's `segment.bytes` (RecordBatchTooLargeException). The partition is parked
 *   and retried with backoff, so this increments once per retry while the condition persists. Non-zero
 *   indicates a partition holding a batch larger than the current `segment.bytes`; raise `segment.bytes` above the
 *   batch size to resume. See DisklessLeaderEndPoint.clampRecordsToSegment.
 * - ConsolidationTierRebuildRequests: count of times the consolidation fetcher on this broker got
 *   `OFFSET_MOVED_TO_TIERED_STORAGE`, which starts a tier state rebuild. A rebuild that fails and retries counts again.
 *   The count resets when the broker stops the replica. The WAL prune moves the WAL start without
 *   reading the fetch position of the replicas, so a replica that lags can rebuild once per remote segment.
 *   A count that keeps rising for a partition points at a fetcher that the prune outruns.
 * - ConsolidationRemotePrefixUnknown: 1 while a WAL-gap fetch is waiting on RLMM to decide `OFFSET_MOVED`
 *   vs never-tiered `OFFSET_OUT_OF_RANGE` (unregistered, not ready, list failed, a covering segment
 *   still transitional, or no readable coverage while `requestedOffset >= walStartOffset` or
 *   `crossTier` is still below `disklessStartOffset`, including a bounded `CrossTierLogStartCache`
 *   TTL wait). Resets to 0 once decided.
 *   Broker aggregate is the count of waiting partitions. Alert semantics: the
 *   `ConsolidationRemotePrefixUnknown` row in `docs/inkless/DISKLESS_CONSOLIDATION.md`.
 */
class ConsolidationMetrics(time: Time = Time.SYSTEM) extends Closeable {
  private val TotalLag = "ConsolidationTotalLag"
  private val LocalLag = "ConsolidationLocalLag"
  private val DeletableMessages = "ConsolidationDeletableMessages"
  private val OversizedBatch = "ConsolidationOversizedBatch"
  private val TierRebuildRequests = "ConsolidationTierRebuildRequests"
  private val RemotePrefixUnknown = "ConsolidationRemotePrefixUnknown"
  private val RegisteredPartitions = "ConsolidationRegisteredPartitions"
  private val LocalLaggingPartitions = "ConsolidationLocalLaggingPartitions"
  private val LocalLaggingTopics = "ConsolidationLocalLaggingTopics"
  private val TotalLaggingPartitions = "ConsolidationTotalLaggingPartitions"
  private val TotalLaggingTopics = "ConsolidationTotalLaggingTopics"
  private val LocalLagMax = "ConsolidationLocalLagMax"
  private val TotalLagMax = "ConsolidationTotalLagMax"
  private val LocalLagMaxAgeMs = "ConsolidationLocalLagMaxAgeMs"

  private val metricsGroup = new KafkaMetricsGroup("io.aiven.inkless.consolidation", "ConsolidationMetrics")

  private val totalLagByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val localLagByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val localLagTimestampByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val deletableByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val oversizedBatchByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val tierRebuildRequestsByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val remotePrefixUnknownByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()
  private val remotePrefixGenerationByPartition = new ConcurrentHashMap[TopicPartition, AtomicLong]()

  // Broker-level aggregate gauges (sum, counts, max, and age across registered partitions)
  metricsGroup.newGauge(TotalLag, () => sumValues(totalLagByPartition))
  metricsGroup.newGauge(LocalLag, () => sumValues(localLagByPartition))
  metricsGroup.newGauge(DeletableMessages, () => sumValues(deletableByPartition))
  metricsGroup.newGauge(OversizedBatch, () => sumValues(oversizedBatchByPartition))
  metricsGroup.newGauge(TierRebuildRequests, () => sumValues(tierRebuildRequestsByPartition))
  metricsGroup.newGauge(RemotePrefixUnknown, () => sumValues(remotePrefixUnknownByPartition))
  metricsGroup.newGauge(RegisteredPartitions, () => localLagByPartition.size.toLong)
  metricsGroup.newGauge(LocalLaggingPartitions, () => countLaggingPartitions(localLagByPartition))
  metricsGroup.newGauge(LocalLaggingTopics, () => countLaggingTopics(localLagByPartition))
  metricsGroup.newGauge(TotalLaggingPartitions, () => countLaggingPartitions(totalLagByPartition))
  metricsGroup.newGauge(TotalLaggingTopics, () => countLaggingTopics(totalLagByPartition))
  metricsGroup.newGauge(LocalLagMax, () => maxValue(localLagByPartition))
  metricsGroup.newGauge(TotalLagMax, () => maxValue(totalLagByPartition))
  metricsGroup.newGauge(LocalLagMaxAgeMs, () => maxLocalLagAgeMs)

  def registerPartition(tp: TopicPartition): Unit = {
    val tags = Map("topic" -> tp.topic, "partition" -> tp.partition.toString).asJava

    totalLagByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(TotalLag, () => value.get, tags)
      value
    }).set(0)
    localLagByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(LocalLag, () => value.get, tags)
      value
    }).set(0)
    localLagTimestampByPartition.computeIfAbsent(tp, _ => new AtomicLong(RecordBatch.NO_TIMESTAMP))
      .set(RecordBatch.NO_TIMESTAMP)
    deletableByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(DeletableMessages, () => value.get, tags)
      value
    }).set(0)
    // Monotonic event count; do not reset an existing value on re-registration.
    oversizedBatchByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(OversizedBatch, () => value.get, tags)
      value
    })
    // Monotonic event count, like the oversized batch count.
    tierRebuildRequestsByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(TierRebuildRequests, () => value.get, tags)
      value
    })
    // Resets to 0 on re-arm so a previous WAL-gap wait does not survive re-registration.
    // Bumps the generation so an in-flight fetch from the previous arm cannot restore the latch.
    remotePrefixGenerationByPartition.computeIfAbsent(tp, _ => new AtomicLong(0L)).incrementAndGet()
    remotePrefixUnknownByPartition.computeIfAbsent(tp, _ => {
      val value = new AtomicLong(0)
      metricsGroup.newGauge(RemotePrefixUnknown, () => value.get, tags)
      value
    }).set(0)
  }

  def updateTotalLag(tp: TopicPartition, lag: Long): Unit =
    Option(totalLagByPartition.get(tp)).foreach(_.set(lag))

  def updateLocalLag(tp: TopicPartition, lag: Long): Unit =
    updateLocalLag(tp, lag, RecordBatch.NO_TIMESTAMP)

  def updateLocalLag(tp: TopicPartition, lag: Long, lastRecordTimestampMs: Long): Unit = {
    Option(localLagByPartition.get(tp)).foreach(_.set(lag))
    Option(localLagTimestampByPartition.get(tp)).foreach { ts =>
      if (lag <= 0L) {
        ts.set(RecordBatch.NO_TIMESTAMP)
      } else if (lastRecordTimestampMs >= 0L) {
        ts.set(lastRecordTimestampMs)
      } else {
        // An empty lagging fetch has no record timestamp. Seed with now if no lagging
        // timestamp exists yet so stall duration grows without inheriting a record
        // timestamp from before an idle period.
        ts.compareAndSet(RecordBatch.NO_TIMESTAMP, time.milliseconds())
      }
    }
  }

  def updateDeletableMessages(tp: TopicPartition, count: Long): Unit =
    Option(deletableByPartition.get(tp)).foreach(_.set(count))

  def recordOversizedBatch(tp: TopicPartition): Unit =
    Option(oversizedBatchByPartition.get(tp)).foreach(_.incrementAndGet())

  def recordTierRebuildRequest(tp: TopicPartition): Unit =
    Option(tierRebuildRequestsByPartition.get(tp)).foreach(_.incrementAndGet())

  def remotePrefixGeneration(tp: TopicPartition): Long =
    Option(remotePrefixGenerationByPartition.get(tp)).map(_.get).getOrElse(0L)

  // Called when the consolidation fetcher drops a partition. Classic partitions never registered
  // here, so this is a no-op for them.
  def bumpRemotePrefixGeneration(tp: TopicPartition): Unit = {
    Option(remotePrefixGenerationByPartition.get(tp)).foreach { generation =>
      generation.incrementAndGet()
      Option(remotePrefixUnknownByPartition.get(tp)).foreach(_.set(0L))
    }
  }

  def setRemotePrefixUnknown(tp: TopicPartition, unknown: Boolean): Unit =
    setRemotePrefixUnknown(tp, unknown, remotePrefixGeneration(tp))

  def setRemotePrefixUnknown(tp: TopicPartition, unknown: Boolean, generation: Long): Unit = {
    if (!generationMatches(tp, generation)) {
      return
    }
    if (unknown) {
      val tags = Map("topic" -> tp.topic, "partition" -> tp.partition.toString).asJava
      // unknown=true creates the gauge if needed so a WAL-gap fetch can mark the wait.
      remotePrefixUnknownByPartition.computeIfAbsent(tp, _ => {
        val value = new AtomicLong(0)
        metricsGroup.newGauge(RemotePrefixUnknown, () => value.get, tags)
        value
      }).set(1L)
    } else {
      Option(remotePrefixUnknownByPartition.get(tp)).foreach(_.set(0L))
    }
    if (!generationMatches(tp, generation)) {
      Option(remotePrefixUnknownByPartition.get(tp)).foreach(_.set(0L))
    }
  }

  private def generationMatches(tp: TopicPartition, generation: Long): Boolean =
    Option(remotePrefixGenerationByPartition.get(tp)).exists(_.get == generation)

  def unregisterPartition(tp: TopicPartition): Unit = {
    // Bump and keep the generation counter. Deleting it would let re-register reuse 1
    // and an in-flight fetch that captured 1 could restore the latch after stopPartitions.
    bumpRemotePrefixGeneration(tp)
    val tags = Map("topic" -> tp.topic, "partition" -> tp.partition.toString).asJava
    totalLagByPartition.remove(tp)
    localLagByPartition.remove(tp)
    localLagTimestampByPartition.remove(tp)
    deletableByPartition.remove(tp)
    oversizedBatchByPartition.remove(tp)
    tierRebuildRequestsByPartition.remove(tp)
    remotePrefixUnknownByPartition.remove(tp)
    metricsGroup.removeMetric(TotalLag, tags)
    metricsGroup.removeMetric(LocalLag, tags)
    metricsGroup.removeMetric(DeletableMessages, tags)
    metricsGroup.removeMetric(OversizedBatch, tags)
    metricsGroup.removeMetric(TierRebuildRequests, tags)
    metricsGroup.removeMetric(RemotePrefixUnknown, tags)
  }

  override def close(): Unit = {
    // Using same keys to unregister all partition-level metrics
    val partitions = (totalLagByPartition.keys.asScala ++ remotePrefixUnknownByPartition.keys.asScala ++
      remotePrefixGenerationByPartition.keys.asScala).toSet
    partitions.foreach(unregisterPartition)
    remotePrefixGenerationByPartition.clear()
    // Unregistering aggregated metrics
    metricsGroup.removeMetric(TotalLag)
    metricsGroup.removeMetric(LocalLag)
    metricsGroup.removeMetric(DeletableMessages)
    metricsGroup.removeMetric(OversizedBatch)
    metricsGroup.removeMetric(TierRebuildRequests)
    metricsGroup.removeMetric(RemotePrefixUnknown)
    metricsGroup.removeMetric(RegisteredPartitions)
    metricsGroup.removeMetric(LocalLaggingPartitions)
    metricsGroup.removeMetric(LocalLaggingTopics)
    metricsGroup.removeMetric(TotalLaggingPartitions)
    metricsGroup.removeMetric(TotalLaggingTopics)
    metricsGroup.removeMetric(LocalLagMax)
    metricsGroup.removeMetric(TotalLagMax)
    metricsGroup.removeMetric(LocalLagMaxAgeMs)
  }

  private def sumValues(map: ConcurrentHashMap[TopicPartition, AtomicLong]): Long =
    map.values.asScala.foldLeft(0L)(_ + _.get)

  private def maxValue(map: ConcurrentHashMap[TopicPartition, AtomicLong]): Long = {
    var max = 0L
    map.forEach((_, value) => {
      val v = value.get
      if (v > max) max = v
    })
    max
  }

  private def maxLocalLagAgeMs: Long = {
    val now = time.milliseconds()
    var maxAge = 0L
    localLagTimestampByPartition.forEach { (tp, tsRef) =>
      val ts = tsRef.get
      if (ts >= 0L && Option(localLagByPartition.get(tp)).exists(_.get > 0L)) {
        val age = Math.max(0L, now - ts)
        if (age > maxAge) maxAge = age
      }
    }
    maxAge
  }

  private def countLaggingPartitions(map: ConcurrentHashMap[TopicPartition, AtomicLong]): Long = {
    var count = 0L
    map.forEach((_, value) => if (value.get > 0L) count += 1L)
    count
  }

  private def countLaggingTopics(map: ConcurrentHashMap[TopicPartition, AtomicLong]): Long = {
    val topics = mutable.HashSet.empty[String]
    map.forEach((tp, value) => if (value.get > 0L) topics.add(tp.topic))
    topics.size.toLong
  }
}
