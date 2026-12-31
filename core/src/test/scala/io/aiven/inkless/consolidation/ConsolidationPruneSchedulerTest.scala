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
import org.apache.kafka.common.utils.MockTime
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test
import org.mockito.Mockito._

import java.time.Duration
import java.util
import java.util.Random
import java.util.random.RandomGenerator
import scala.jdk.CollectionConverters._

class ConsolidationPruneSchedulerTest {

  private val brokerId = 1
  private val intervalMs = 60_000L
  private val topicId = Uuid.randomUuid()

  private def tip(partition: Int): TopicIdPartition =
    new TopicIdPartition(topicId, new TopicPartition("cons-topic", partition))

  private def fixedRandom(fraction: Double): RandomGenerator = new RandomGenerator {
    override def nextLong(): Long = 0L
    override def nextLong(bound: Long): Long =
      math.min(bound - 1, math.max(0L, (bound * fraction).toLong))
  }

  @Test
  def testInitialSpreadAndSteadyStateJitter(): Unit = {
    val time = new MockTime(0L, 0L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val partitions = (0 until 20).map(tip).toSet
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(partitions.asJava)

    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofMillis(intervalMs), new Random(42L))

    val firstDueMs = scala.collection.mutable.Map.empty[TopicIdPartition, Long]
    val secondDueMs = scala.collection.mutable.Map.empty[TopicIdPartition, Long]

    // Step across 3 full intervals in 500 ms ticks.
    for (elapsed <- 0L to (3 * intervalMs) by 500L) {
      time.setCurrentTimeMs(elapsed)
      scheduler.getReadyPartitions().asScala.foreach { p =>
        if (!firstDueMs.contains(p)) {
          firstDueMs(p) = elapsed
        } else if (!secondDueMs.contains(p)) {
          secondDueMs(p) = elapsed
        }
      }
    }

    assertEquals(partitions, firstDueMs.keySet.toSet)
    assertEquals(partitions, secondDueMs.keySet.toSet)
    // Initial schedules should spread across [0, intervalMs) instead of firing in one burst.
    assertTrue(firstDueMs.values.toSet.size > 10)
    firstDueMs.foreach { case (p, first) =>
      assertTrue(first >= 0L && first <= intervalMs, s"Initial due $first outside [0, $intervalMs]")
      val delta = secondDueMs(p) - first
      // Steady-state jitter is +/-25%, plus at most one 500 ms tick rounding.
      val minExpected = (intervalMs * 0.75).toLong
      val maxExpected = (intervalMs * 1.25).toLong + 500L
      assertTrue(delta >= minExpected && delta <= maxExpected,
        s"Steady-state delta $delta outside [$minExpected, $maxExpected] for $p")
    }
  }

  @Test
  def testPeriodicRefreshEnrollsNewLeadersDropsDemotedAndKeepsSchedules(): Unit = {
    val time = new MockTime(0L, 0L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val p0 = tip(0)
    val p1 = tip(1)
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0))

    // Fixed random at 0.5 schedules new partitions at now + 30_000 ms.
    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofMillis(intervalMs), fixedRandom(0.5))

    assertTrue(scheduler.getReadyPartitions().isEmpty)
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Within the 5 s refresh window, the scheduler skips metadata rescans.
    time.sleep(4_500L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // After 5 s, refresh picks up p1 while keeping p0's original due time (30_000 ms).
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0, p1))
    time.sleep(500L) // t = 5_000 ms
    assertTrue(scheduler.getReadyPartitions().isEmpty)
    verify(view, times(2)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Demote p0 before its due time. The refresh at t = 10_000 ms drops it.
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p1))
    time.sleep(5_000L) // t = 10_000 ms
    assertTrue(scheduler.getReadyPartitions().isEmpty)

    // At t = 30_000 ms, demoted p0 doesn't fire; at t = 35_000 ms, p1 fires.
    time.setCurrentTimeMs(30_000L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)
    time.setCurrentTimeMs(35_000L)
    assertEquals(util.List.of(p1), scheduler.getReadyPartitions())
  }

  @Test
  def testRescheduleImmediatelyDrainsCappedBacklogOnNextTick(): Unit = {
    val time = new MockTime()
    val view = mock(classOf[InklessMetadataView])
    val p0 = tip(0)
    val p1 = tip(1)
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0))

    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofMillis(intervalMs), fixedRandom(0.0))

    // At t = 0, p0 is due immediately and rescheduled ~45 s out (0.75 * 60_000 ms).
    assertEquals(util.List.of(p0), scheduler.getReadyPartitions())

    // Simulate hitting the batch cap on p0. Rescheduling makes it due on the next tick.
    scheduler.rescheduleImmediately(p0)
    // Rescheduling an unknown/demoted partition is a no-op.
    scheduler.rescheduleImmediately(p1)

    time.sleep(500L)
    assertEquals(util.List.of(p0), scheduler.getReadyPartitions())

    // Without another rescheduleImmediately call, p0 returns to its steady-state interval.
    time.sleep(500L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)
  }

  @Test
  def testRefreshFailureIsRateLimited(): Unit = {
    val time = new MockTime()
    val view = mock(classOf[InklessMetadataView])
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenThrow(new IllegalArgumentException("invalid boolean config"))

    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofMillis(intervalMs), fixedRandom(0.0))

    assertThrows(classOf[IllegalArgumentException], () => scheduler.getReadyPartitions())
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Subsequent 500 ms ticks inside the 5 s refresh window don't re-throw or hammer metadata.
    time.sleep(500L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)
    time.sleep(4_000L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Once 5 s elapses, the next tick retries the scan.
    time.sleep(500L)
    assertThrows(classOf[IllegalArgumentException], () => scheduler.getReadyPartitions())
    verify(view, times(2)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)
  }

  @Test
  def testOverduePartitionsAfterOutageRespreadInsteadOfBursting(): Unit = {
    val time = new MockTime(0L, 0L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val p0 = tip(0)
    val p1 = tip(1)
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0, p1))

    // Fixed random at 0.5 schedules initial due at 30_000 ms, and re-spreads at now + 30_000 ms.
    val scheduler = new ConsolidationPruneScheduler(
      time, view, brokerId, Duration.ofMillis(intervalMs), fixedRandom(0.5))

    assertTrue(scheduler.getReadyPartitions().isEmpty)

    // Simulate a 5-minute control-plane outage where no ticks ran (due = 30_000, now = 300_000).
    time.setCurrentTimeMs(300_000L)
    assertTrue(scheduler.getReadyPartitions().isEmpty,
      "Partitions overdue by more than one full interval should re-spread instead of bursting")

    // Re-spread due time is 300_000 + 30_000 = 330_000 ms.
    time.setCurrentTimeMs(330_000L)
    assertEquals(Set(p0, p1), scheduler.getReadyPartitions().asScala.toSet)
  }
}
