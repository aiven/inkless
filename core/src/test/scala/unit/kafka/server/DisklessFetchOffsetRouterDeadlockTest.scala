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

import io.aiven.inkless.consume.FetchOffsetHandler
import kafka.server.DisklessFetchOffsetRouter.ClassicSearchRange
import kafka.server.metadata.InklessMetadataView
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsTopicResponse
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record.internal.FileRecords.TimestampAndOffset
import org.apache.kafka.common.requests.ListOffsetsRequest
import org.apache.kafka.metadata.PartitionRegistration
import org.apache.kafka.server.purgatory.{DelayedOperationPurgatory, DelayedRemoteListOffsets, ListOffsetsPartitionStatus, TopicPartitionOperationKey}
import org.apache.kafka.storage.internals.log.OffsetResultHolder.FileRecordsOrError
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, Test}
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito._

import java.lang.management.ManagementFactory
import java.util
import java.util.Optional
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, CyclicBarrier, TimeUnit}
import java.util.function.Consumer
import scala.jdk.CollectionConverters._

/**
 * Regression test for an ABBA deadlock between two `DelayedRemoteListOffsets` operations that watch a shared
 * partition of a deleted diskless topic. Completing that partition's future under one operation's lock wakes the
 * purgatory, which needs the other operation's lock. A barrier makes the interleaving deterministic.
 *
 * Uses the real router, purgatory, and operations; mocks the metadata view and the fetch offset job.
 */
class DisklessFetchOffsetRouterDeadlockTest {

  private val topic = "diskless-topic"
  private val shared = new TopicPartition(topic, 2)
  // A pending live partition per operation keeps it open and lets each thread lock its own operation.
  private val a = new TopicPartition("live-topic", 0)
  private val b = new TopicPartition("live-topic", 1)

  private val purgatory = new DelayedOperationPurgatory[DelayedRemoteListOffsets]("RemoteListOffsets", 0)

  private val router = {
    val metadataView = mock(classOf[InklessMetadataView])
    when(metadataView.getDisklessLeaderEpoch(any())).thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    // Mockito defaults classicToDisklessStartOffset to 0; without consolidation the router takes the pure diskless path.
    new DisklessFetchOffsetRouter(metadataView, false, false, 0, purgatory)
  }

  // The futures the mocked job hands out, keyed by (operation, partition).
  private val lookups = new ConcurrentHashMap[(String, TopicPartition), CompletableFuture[FileRecordsOrError]]()

  private def newJob(op: String): FetchOffsetHandler.Job = {
    val job = mock(classOf[FetchOffsetHandler.Job])
    when(job.add(any(), any())).thenAnswer { inv =>
      val f = new CompletableFuture[FileRecordsOrError]()
      lookups.put((op, inv.getArgument[TopicPartition](0)), f)
      f
    }
    when(job.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    job
  }

  private def route(job: FetchOffsetHandler.Job, tp: TopicPartition): ListOffsetsPartitionStatus =
    router.route(job, () => throw new AssertionError("no fallback job expected"), tp,
      new ListOffsetsPartition().setPartitionIndex(tp.partition).setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP),
      ListOffsetsRequest.CONSUMER_REPLICA_ID, 9.toShort, _ => None, (_, _) => true, _ => ClassicSearchRange.Unknown,
      (_, _, _) => throw new AssertionError("no classic lookup expected"))

  @AfterEach
  def tearDown(): Unit = purgatory.shutdown()

  @Test
  def testTopicDeleteWithPendingDisklessListOffsetsDoesNotDeadlock(): Unit = {
    val topicDeleted = new AtomicBoolean(false)
    val barrierTripped = new AtomicBoolean(false)
    val bothLocked = new CyclicBarrier(2, () => barrierTripped.set(true))
    val responses = new ConcurrentHashMap[String, util.Collection[ListOffsetsTopicResponse]]()

    def newOp(name: String, partitions: Seq[TopicPartition]): DelayedRemoteListOffsets = {
      val job = newJob(name)
      // LinkedHashMap keeps `shared` first.
      val status = new util.LinkedHashMap[TopicPartition, ListOffsetsPartitionStatus]()
      partitions.foreach(tp => status.put(tp, route(job, tp)))
      val firstFailure = new AtomicBoolean(true)
      val partitionOrException: Consumer[TopicPartition] = tp => {
        // The first failure of each operation waits until both threads hold their own operation lock.
        if (firstFailure.getAndSet(false)) bothLocked.await(10, TimeUnit.SECONDS)
        throw new UnknownTopicOrPartitionException(s"$tp deleted")
      }
      val op = new DelayedRemoteListOffsets(60000L, 9, status, partitionOrException,
        (t: String) => t != topic || !topicDeleted.get,
        (r: util.Collection[ListOffsetsTopicResponse]) => { responses.put(name, r); () })
      assertFalse(purgatory.tryCompleteElseWatch(op,
        partitions.map(tp => new TopicPartitionOperationKey(tp)).asJava), s"$name should be pending")
      op
    }

    newOp("aOp", Seq(shared, a))
    newOp("bOp", Seq(shared, b))
    assertEquals(2, purgatory.numDelayed())
    topicDeleted.set(true)

    val workerErrors = new ConcurrentHashMap[String, Throwable]()
    def startThread(name: String, body: => Unit): Thread = {
      val thread = new Thread(() => {
        try body catch {
          case e: Throwable => workerErrors.put(name, e)
        }
      }, name)
      thread.setDaemon(true)
      thread.start()
      thread
    }
    val metadataLoader = startThread("test-metadata-loader-event-handler",
      purgatory.checkAndComplete(new TopicPartitionOperationKey(a)))
    val fetchOffsetPool = startThread("test-inkless-fetch-offset-metadata",
      lookups.get(("bOp", b)).complete(new FileRecordsOrError(Optional.empty(),
        Optional.of(new TimestampAndOffset(1L, 42L, Optional.empty())))))

    val deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
    def remainingMillis: Long = math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()))
    metadataLoader.join(remainingMillis)
    fetchOffsetPool.join(remainingMillis)

    val threads = ManagementFactory.getThreadMXBean
    val testThreadIds = Set(metadataLoader.getId, fetchOffsetPool.getId)
    val deadlocked = Option(threads.findDeadlockedThreads()).map(_.toSet).getOrElse(Set.empty).intersect(testThreadIds)
    assertTrue(deadlocked.isEmpty, s"ABBA deadlock between $deadlocked; responses: ${responses.keySet()}")
    assertFalse(metadataLoader.isAlive, "the metadata loader thread must finish")
    assertFalse(fetchOffsetPool.isAlive, "the fetch offset pool thread must finish")
    assertTrue(barrierTripped.get(), "both threads must reach the barrier holding their own operation lock")
    assertTrue(workerErrors.isEmpty, s"worker threads failed: $workerErrors")

    // Complete aOp's remaining lookup; a missed wake-up leaves aOp pending and its response absent.
    lookups.get(("aOp", a)).complete(new FileRecordsOrError(Optional.empty(),
      Optional.of(new TimestampAndOffset(1L, 42L, Optional.empty()))))

    assertEquals(Set("aOp", "bOp"), responses.keySet().asScala)
    def errors(name: String): Map[(String, Int), Short] =
      responses.get(name).asScala.flatMap { topicResponse =>
        topicResponse.partitions.asScala.map(p => (topicResponse.name, p.partitionIndex) -> p.errorCode)
      }.toMap
    assertEquals(Map(
      (shared.topic, shared.partition) -> Errors.UNKNOWN_TOPIC_OR_PARTITION.code,
      (a.topic, a.partition) -> Errors.NONE.code,
    ), errors("aOp"))
    assertEquals(Map(
      (shared.topic, shared.partition) -> Errors.UNKNOWN_TOPIC_OR_PARTITION.code,
      (b.topic, b.partition) -> Errors.NONE.code,
    ), errors("bOp"))
  }
}
