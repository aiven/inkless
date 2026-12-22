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
import org.apache.kafka.common.TopicIdPartition
import org.apache.kafka.common.utils.Time

import java.time.Duration
import java.util
import java.util.random.RandomGenerator
import scala.jdk.CollectionConverters.{CollectionHasAsScala, SeqHasAsJava}

/**
 * Schedules per-partition consolidated WAL pruning across partitions led by one broker.
 *
 * <p>Spreads led partitions uniformly across the cleanup interval on enrollment with +/-25%
 * steady-state jitter, and refreshes leadership every {@code min(5 s, pruneInterval)}. When a prune
 * hits the batch cap, the pruner can reschedule that partition immediately on the next tick.
 *
 * <p>Not thread-safe: callers must invoke methods from one scheduler task.
 */
class ConsolidationPruneScheduler(
  time: Time,
  metadataView: InklessMetadataView,
  brokerId: Int,
  pruneInterval: Duration,
  random: RandomGenerator
) {

  private val intervalMs: Long = math.max(1L, pruneInterval.toMillis)
  private val jitterMs: Long = intervalMs / 4
  private val refreshIntervalMs: Long = math.min(ConsolidationPruneScheduler.MaxRefreshIntervalMs, intervalMs)

  private var nextPruneMs: Map[TopicIdPartition, Long] = Map.empty
  private var nextRefreshMs: Long = Long.MinValue

  /**
   * Returns led partitions due for pruning at the current time and reschedules them.
   */
  def getReadyPartitions(): util.List[TopicIdPartition] = {
    val nowMs = time.milliseconds()
    if (nowMs >= nextRefreshMs) {
      // Advance nextRefreshMs before scanning so a failing metadata read stays rate-limited
      // instead of throwing on every 500 ms tick.
      nextRefreshMs = nowMs + refreshIntervalMs
      val led = metadataView.getConsolidatingDisklessLeaderTopicPartitions(brokerId).asScala
      nextPruneMs = led.iterator.map { partition =>
        partition -> nextPruneMs.getOrElse(partition, nowMs + random.nextLong(intervalMs))
      }.toMap
    }

    val ready = List.newBuilder[TopicIdPartition]
    val updates = List.newBuilder[(TopicIdPartition, Long)]
    nextPruneMs.foreach { case (partition, dueMs) =>
      if (dueMs <= nowMs) {
        if (nowMs - dueMs > intervalMs) {
          // After a control-plane outage or long pause, re-spread stale schedules across one
          // interval instead of draining every led partition in a synchronized burst.
          updates += (partition -> (nowMs + random.nextLong(intervalMs)))
        } else {
          ready += partition
          updates += (partition -> nextJitteredDueMs(nowMs))
        }
      }
    }
    val updatedEntries = updates.result()
    if (updatedEntries.nonEmpty) {
      nextPruneMs ++= updatedEntries
    }
    ready.result().asJava
  }

  /**
   * Marks a still-led partition due on the next tick so capped backlogs keep draining.
   */
  def rescheduleImmediately(partition: TopicIdPartition): Unit = {
    if (nextPruneMs.contains(partition)) {
      nextPruneMs += (partition -> time.milliseconds())
    }
  }

  private def nextJitteredDueMs(nowMs: Long): Long = {
    val jitterOffset = if (jitterMs > 0) random.nextLong(2 * jitterMs) - jitterMs else 0L
    nowMs + intervalMs + jitterOffset
  }
}

object ConsolidationPruneScheduler {
  val MaxRefreshIntervalMs: Long = 5_000L
}
