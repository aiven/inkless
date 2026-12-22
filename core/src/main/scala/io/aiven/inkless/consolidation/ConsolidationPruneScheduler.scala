/*
 * Inkless
 * Copyright (C) 2026 Aiven OY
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

import kafka.server.metadata.InklessMetadataView
import kafka.utils.Logging
import org.apache.kafka.common.TopicIdPartition
import org.apache.kafka.common.utils.Time
import org.apache.kafka.image.{ConfigurationsImage, TopicsImage}

import java.time.Duration
import java.util
import java.util.random.RandomGenerator
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/**
 * Schedules per-partition consolidated WAL pruning across this broker's led partitions.
 *
 * Unlike `RetentionEnforcementScheduler`, only each partition's KRaft leader prunes it, so
 * delays center on `pruneInterval` with +/-25% jitter and no broker-count multiplier.
 * Newly discovered leader partitions spread uniformly across `[0, pruneInterval)` to avoid a
 * startup or post-failover burst.
 */
class ConsolidationPruneScheduler private[consolidation] (
  time: Time,
  metadataView: InklessMetadataView,
  brokerId: Int,
  pruneInterval: Duration,
  random: RandomGenerator,
  minRefreshIntervalMs: Long
) extends Logging {

  def this(
    time: Time,
    metadataView: InklessMetadataView,
    brokerId: Int,
    pruneInterval: Duration,
    random: RandomGenerator
  ) = this(
    time,
    metadataView,
    brokerId,
    pruneInterval,
    random,
    // Cap the refresh floor at pruneInterval so short test intervals pick up changes immediately.
    math.min(ConsolidationPruneScheduler.DefaultMinRefreshIntervalMs, math.max(0L, pruneInterval.toMillis))
  )

  private val queueLock = new Object()

  // Scala's PriorityQueue is a max-heap, so invert the ordering to pop the earliest deadline first.
  private val queue = mutable.PriorityQueue.empty[ScheduledPartition](
    Ordering.by[ScheduledPartition, Long](_.nextPruneTimeMs).reverse
  )

  // `inQueue` mirrors membership in `queue` so a partition that loses and regains leadership
  // before its prior entry pops doesn't accumulate duplicate queue entries.
  private val inQueue = mutable.HashSet.empty[TopicIdPartition]
  private var knownPartitions: Set[TopicIdPartition] = Set.empty

  private var initialized: Boolean = false
  private var lastTopicsImage: TopicsImage = _
  private var lastConfigsImage: ConfigurationsImage = _
  private var lastRefreshMs: Long = Long.MinValue

  /**
   * Returns leader partitions whose scheduled prune time has arrived and reschedules them.
   */
  def getReadyPartitions(): util.List[TopicIdPartition] = {
    val nowMs = time.milliseconds()
    queueLock.synchronized {
      refreshKnownPartitionsIfNeeded(nowMs)

      val ready = new util.ArrayList[TopicIdPartition]()
      while (queue.nonEmpty && queue.head.nextPruneTimeMs <= nowMs) {
        val entry = queue.dequeue()
        inQueue.remove(entry.partition)
        if (knownPartitions.contains(entry.partition)) {
          ready.add(entry.partition)
        } else {
          debug(s"Dropped non-leader or removed partition ${entry.partition} from consolidation prune queue")
        }
      }

      ready.forEach { partition =>
        if (inQueue.add(partition)) {
          queue.enqueue(ScheduledPartition(partition, nextCheckMs(nowMs)))
        }
      }

      ready
    }
  }

  private def refreshKnownPartitionsIfNeeded(nowMs: Long): Unit = {
    val token = metadataView.topicConfigImageToken()
    val imageChanged = !initialized || token == null ||
      (token._1 ne lastTopicsImage) || (token._2 ne lastConfigsImage)
    if (!imageChanged) {
      return
    }
    // Defer rapid refreshes without updating the cached image refs so pending changes still apply
    // once minRefreshIntervalMs elapses.
    if (initialized && minRefreshIntervalMs > 0 && nowMs - lastRefreshMs < minRefreshIntervalMs) {
      return
    }

    val newKnown = metadataView.getConsolidatingDisklessLeaderTopicPartitions(brokerId).asScala.toSet
    newKnown.foreach { partition =>
      if (inQueue.add(partition)) {
        queue.enqueue(ScheduledPartition(partition, initialCheckMs(nowMs)))
      }
    }
    knownPartitions = newKnown
    if (token != null) {
      lastTopicsImage = token._1
      lastConfigsImage = token._2
    }
    lastRefreshMs = nowMs
    initialized = true
  }

  private def initialCheckMs(nowMs: Long): Long = {
    val intervalMs = math.max(0L, pruneInterval.toMillis)
    if (intervalMs == 0L) nowMs else nowMs + random.nextLong(intervalMs)
  }

  private def nextCheckMs(nowMs: Long): Long = {
    val intervalMs = math.max(0L, pruneInterval.toMillis)
    val jitterMs = (intervalMs * ConsolidationPruneScheduler.JitterPercentage).toLong
    if (jitterMs > 0L) {
      val baseDelayMs = intervalMs - jitterMs
      nowMs + baseDelayMs + random.nextLong(jitterMs * 2L)
    } else {
      nowMs + intervalMs
    }
  }

  // Visible for testing.
  private[consolidation] def dumpQueue(): Seq[ScheduledPartition] = {
    queueLock.synchronized {
      queue.toSeq.sortBy(_.nextPruneTimeMs)
    }
  }
}

private[consolidation] object ConsolidationPruneScheduler {
  val DefaultMinRefreshIntervalMs: Long = 5000L
  val JitterPercentage: Double = 0.25
}

private[consolidation] final case class ScheduledPartition(
  partition: TopicIdPartition,
  nextPruneTimeMs: Long
)
