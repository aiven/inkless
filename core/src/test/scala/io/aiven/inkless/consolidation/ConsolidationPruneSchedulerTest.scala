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
import org.apache.kafka.common.{TopicIdPartition, Uuid}
import org.apache.kafka.common.utils.MockTime
import org.apache.kafka.image.{ConfigurationsImage, TopicsImage}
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
  private val interval = Duration.ofMinutes(1)
  private val topicId = Uuid.randomUuid()
  private val p0 = new TopicIdPartition(topicId, 0, "topic-a")
  private val p1 = new TopicIdPartition(topicId, 1, "topic-a")
  private val p2 = new TopicIdPartition(topicId, 2, "topic-a")

  private def fixedRandom(value: Long): RandomGenerator = new RandomGenerator {
    override def nextLong(): Long = value
    override def nextLong(bound: Long): Long = math.min(value, bound - 1)
  }

  @Test
  def testInitialSpreadAndJitterWithoutBrokerCountMultiplier(): Unit = {
    val time = new MockTime(0L, 1_000_000L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val topics = mock(classOf[TopicsImage])
    val configs = mock(classOf[ConfigurationsImage])

    when(view.topicConfigImageToken()).thenReturn((topics, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(p0, p1, p2))

    val scheduler = new ConsolidationPruneScheduler(time, view, brokerId, interval, new Random(42L), 5000L)
    assertTrue(scheduler.getReadyPartitions().isEmpty)

    val initialQueue = scheduler.dumpQueue()
    assertEquals(3, initialQueue.size)
    // All newly enrolled partitions spread inside [now, now + interval).
    initialQueue.foreach { entry =>
      assertTrue(entry.nextPruneTimeMs >= time.milliseconds())
      assertTrue(entry.nextPruneTimeMs < time.milliseconds() + interval.toMillis)
    }

    // Advance to the first scheduled deadline and verify reschedule uses interval +/- 25% (no brokerCount scaling).
    val first = initialQueue.head
    time.sleep(first.nextPruneTimeMs - time.milliseconds())
    val ready = scheduler.getReadyPartitions().asScala
    assertTrue(ready.contains(first.partition))

    val rescheduled = scheduler.dumpQueue().find(_.partition == first.partition).get
    val delayMs = rescheduled.nextPruneTimeMs - time.milliseconds()
    val minDelayMs = (interval.toMillis * 0.75).toLong
    val maxDelayMs = (interval.toMillis * 1.25).toLong
    assertTrue(delayMs >= minDelayMs && delayMs < maxDelayMs,
      s"Expected delay in [$minDelayMs, $maxDelayMs) without brokerCount scaling, got $delayMs")
  }

  @Test
  def testSteadyStateTicksDoNotRescanMetadataWhenImageUnchanged(): Unit = {
    val time = new MockTime(0L, 1_000_000L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val topics = mock(classOf[TopicsImage])
    val configs = mock(classOf[ConfigurationsImage])

    when(view.topicConfigImageToken()).thenReturn((topics, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(p0))

    val scheduler = new ConsolidationPruneScheduler(time, view, brokerId, interval, fixedRandom(10_000L), 5000L)
    scheduler.getReadyPartitions()
    time.sleep(500L)
    scheduler.getReadyPartitions()
    time.sleep(30_000L)
    scheduler.getReadyPartitions()

    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)
  }

  @Test
  def testImageChangeEnrollsNewLeaderAfterMinRefreshFloor(): Unit = {
    val time = new MockTime(0L, 1_000_000L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val topics1 = mock(classOf[TopicsImage])
    val topics2 = mock(classOf[TopicsImage])
    val configs = mock(classOf[ConfigurationsImage])

    when(view.topicConfigImageToken()).thenReturn((topics1, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(p0))

    val scheduler = new ConsolidationPruneScheduler(time, view, brokerId, interval, fixedRandom(10_000L), 5000L)
    scheduler.getReadyPartitions()
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Metadata changes within the 5 s floor: the scheduler defers the refresh and keeps topics1 cached.
    when(view.topicConfigImageToken()).thenReturn((topics2, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId)).thenReturn(util.Set.of(p0, p1))
    time.sleep(2_000L)
    scheduler.getReadyPartitions()
    verify(view, times(1)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)

    // Once the 5 s floor elapses, the scheduler picks up the deferred change even though topics2 didn't change again.
    time.sleep(3_000L)
    scheduler.getReadyPartitions()
    verify(view, times(2)).getConsolidatingDisklessLeaderTopicPartitions(brokerId)
    assertEquals(Set(p0, p1), scheduler.dumpQueue().map(_.partition).toSet)
  }

  @Test
  def testRapidLeaderBounceDoesNotDuplicateQueueEntries(): Unit = {
    val time = new MockTime(0L, 1_000_000L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val topics1 = mock(classOf[TopicsImage])
    val topics2 = mock(classOf[TopicsImage])
    val topics3 = mock(classOf[TopicsImage])
    val configs = mock(classOf[ConfigurationsImage])

    when(view.topicConfigImageToken())
      .thenReturn((topics1, configs))
      .thenReturn((topics2, configs))
      .thenReturn((topics3, configs))
      .thenReturn((topics3, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0))
      .thenReturn(util.Collections.emptySet())
      .thenReturn(util.Set.of(p0))

    val scheduler = new ConsolidationPruneScheduler(time, view, brokerId, interval, fixedRandom(30_000L), 0L)
    scheduler.getReadyPartitions() // enroll p0 for t + 30 s
    time.sleep(5_000L)
    scheduler.getReadyPartitions() // p0 loses leadership (stays lazily in queue)
    time.sleep(5_000L)
    scheduler.getReadyPartitions() // p0 regains leadership before t + 30 s

    assertEquals(1, scheduler.dumpQueue().count(_.partition == p0))

    time.sleep(20_000L)
    val ready = scheduler.getReadyPartitions().asScala
    assertEquals(Seq(p0), ready)
  }

  @Test
  def testDemotedPartitionIsDroppedWhenPopped(): Unit = {
    val time = new MockTime(0L, 1_000_000L, 0L)
    val view = mock(classOf[InklessMetadataView])
    val topics1 = mock(classOf[TopicsImage])
    val topics2 = mock(classOf[TopicsImage])
    val configs = mock(classOf[ConfigurationsImage])

    when(view.topicConfigImageToken())
      .thenReturn((topics1, configs))
      .thenReturn((topics2, configs))
    when(view.getConsolidatingDisklessLeaderTopicPartitions(brokerId))
      .thenReturn(util.Set.of(p0))
      .thenReturn(util.Collections.emptySet())

    val scheduler = new ConsolidationPruneScheduler(time, view, brokerId, interval, fixedRandom(10_000L), 0L)
    scheduler.getReadyPartitions()
    time.sleep(10_000L)

    assertTrue(scheduler.getReadyPartitions().isEmpty)
    assertTrue(scheduler.dumpQueue().isEmpty)
  }
}
