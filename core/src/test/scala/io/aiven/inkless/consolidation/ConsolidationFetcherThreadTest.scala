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

import io.aiven.inkless.consume.{ConcatenatedRecords, FetchHandler, FetchOffsetHandler}
import kafka.cluster.Partition
import kafka.server._
import kafka.server.metadata.InklessMetadataView
import kafka.utils.TestUtils
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.compress.Compression
import org.apache.kafka.common.config.TopicConfig
import org.apache.kafka.common.errors.{KafkaStorageException, RecordBatchTooLargeException}
import org.apache.kafka.common.message.FetchResponseData
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.requests.{FetchRequest, ListOffsetsRequest}
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.record.internal.FileRecords.TimestampAndOffset
import org.apache.kafka.common.record.internal.{BaseRecords, MemoryRecords, SimpleRecord}
import org.apache.kafka.metadata.PartitionRegistration
import org.apache.kafka.server.{LeaderEndPoint, ReplicaFetch, ResultWithPartitions}
import org.apache.kafka.server.config.ReplicationConfigs
import org.apache.kafka.server.common.{MetadataVersion, OffsetAndEpoch}
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.metrics.KafkaYammerMetrics
import org.apache.kafka.server.util.MockTime
import org.apache.kafka.common.InvalidRecordException
import org.apache.kafka.common.utils.{LogCaptureAppender, Utils}
import scala.util.Using
import org.apache.kafka.coordinator.transaction.TransactionLogConfig
import org.apache.kafka.server.purgatory.DelayedOperationPurgatory
import org.apache.kafka.server.storage.log.FetchPartitionData
import org.apache.kafka.storage.internals.checkpoint.LeaderEpochCheckpointFile
import org.apache.kafka.storage.internals.epoch.LeaderEpochFileCache
import org.apache.kafka.storage.internals.log.OffsetResultHolder.FileRecordsOrError
import org.apache.kafka.storage.internals.log.{EpochEntry, LogAppendInfo, LogConfig, LogDirFailureChannel, ProducerStateManagerConfig, UnifiedLog}
import io.aiven.inkless.control_plane.{BatchInfo, BatchMetadata, FindBatchResponse}
import org.apache.kafka.storage.log.metrics.BrokerTopicStats
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyInt, anyLong}
import org.mockito.Mockito.{RETURNS_DEEP_STUBS, atLeastOnce, clearInvocations, doAnswer, doNothing, mock, never, verify, when}

import java.io.File
import java.nio.charset.StandardCharsets
import java.util
import java.util.concurrent.CompletableFuture
import java.util.{Optional, OptionalInt, OptionalLong, Properties}
import scala.jdk.CollectionConverters._
import org.apache.kafka.server.quota.{QuotaFactory, ReplicaQuota, ReplicationQuotaManager}
import org.apache.kafka.server.util.ServerTestUtils

class ConsolidationFetcherThreadTest {

  private val topicPartition = new TopicPartition("test-topic", 0)
  private val failedPartitions = new FailedPartitions
  private var metrics: ConsolidationMetrics = _

  @BeforeEach
  def setUp(): Unit = {
    metrics = new ConsolidationMetrics()
  }

  @AfterEach
  def tearDown(): Unit = {
    metrics.close()
    ServerTestUtils.clearYammerMetrics()
  }

  /**
   * An empty control-plane response must reach the follower as zero bytes with Errors.NONE, because
   * validBytes == 0 is what stops AbstractFetcherThread demoting the partition -- so it keeps its place and
   * is served first next iteration.
   *
   * The fragile hop is clampRecordsToSegment: its "at least one batch is always emitted for progress"
   * applies to trimming a non-empty block and must not become a floor for an empty one.
   *
   * Characterization test -- the handler is stubbed, so it passes with or without the request-level grant;
   * verified non-vacuous by mutation instead. It does not assert the rotation gate, which is upstream code
   * covered against real SQL by FindBatchesFairnessTest.
   */
  @Test
  def testConsolidationFetchPropagatesEmptyControlPlaneResponseAsZeroBytes(): Unit = {
    val highWatermark = 100L
    val topicId = Uuid.randomUuid()
    val topicIdPartition = new TopicIdPartition(topicId, topicPartition)

    val log = mock(classOf[UnifiedLog])
    when(log.logStartOffset).thenReturn(0L)
    when(log.remoteLogEnabled()).thenReturn(false)
    val partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    when(partition.topicPartition).thenReturn(topicPartition)

    val replicaManager = mock(classOf[ReplicaManager], RETURNS_DEEP_STUBS)
    when(replicaManager.getPartitionOrError(topicPartition)).thenReturn(Right(partition))
    when(replicaManager.crossTierEarliestOffset(topicPartition)).thenReturn(OptionalLong.empty())
    val purgatory = new DelayedOperationPurgatory[DelayedConsolidationFetch]("ConsolidationFetchTest", 1, 0)
    when(replicaManager.delayedConsolidationFetchPurgatory).thenReturn(purgatory)

    // The unbudgeted probe reports data, so the delayed op completes and runs the real fetch instead of
    // parking on minBytes. A real record, not a mock: FindBatchResponse has a success() factory, and a
    // partial mock would leave batches() returning null the moment tryComplete starts reading it.
    val probeBatch = new BatchInfo(1L, "probe-object",
      BatchMetadata.of(topicIdPartition, 0L, 64L * 1024 * 1024, 0L, 9L,
        System.currentTimeMillis(), System.currentTimeMillis(), TimestampType.CREATE_TIME))
    val probeResponse = FindBatchResponse.success(util.List.of(probeBatch), 0L, highWatermark)
    when(replicaManager.findDisklessBatches(any())).thenReturn(Some(util.List.of(probeResponse)))

    // The budgeted fetch served this partition nothing: the aggregate budget went to other partitions.
    val fetchHandler = mock(classOf[FetchHandler])
    when(fetchHandler.handle(any(), any())).thenReturn(CompletableFuture.completedFuture(
      util.Map.of(topicIdPartition, new FetchPartitionData(
        Errors.NONE, highWatermark, 0L, MemoryRecords.EMPTY,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false))
    ))

    val props = TestUtils.createBrokerConfig(nodeId = 1)
    val config = KafkaConfig.fromProps(props)
    val endpoint = new DisklessLeaderEndPoint(
      new BrokerEndPoint(0, "localhost", 9092),
      fetchHandler,
      mock(classOf[FetchOffsetHandler]),
      replicaManager,
      config,
      mock(classOf[ReplicaQuota]),
      () => MetadataVersion.LATEST_PRODUCTION,
      () => 1L
    )

    try {
      val requestMap = new java.util.LinkedHashMap[TopicPartition, FetchRequest.PartitionData]()
      requestMap.put(topicPartition, new FetchRequest.PartitionData(topicId, 0L, 0L, 1024 * 1024, Optional.empty()))
      val builder = FetchRequest.Builder
        .forReplica(MetadataVersion.LATEST_PRODUCTION.fetchRequestVersion, 1, 1L, 500, 1, requestMap)
        .setMaxBytes(64 * 1024 * 1024)

      val response = endpoint.fetch(builder)

      val partitionResponse = response.get(topicPartition)
      assertNotNull(partitionResponse)
      // Zero bytes, so AbstractFetcherThread computes validBytes == 0 and does not demote the partition.
      assertEquals(Errors.NONE.code, partitionResponse.errorCode)
      assertEquals(0, partitionResponse.records.sizeInBytes,
        "an unserved partition must return no records, so the fetcher's move-to-end rotation can advance it")
      // The high watermark still comes back, so consolidation lag stays visible while the partition waits.
      assertEquals(highWatermark, partitionResponse.highWatermark)
      assertEquals(0L, partitionResponse.logStartOffset)
    } finally {
      purgatory.shutdown()
    }
  }

  private def createConsolidationFetcherThread(
    replicaManager: ReplicaManager,
    consolidationMetrics: Option[ConsolidationMetrics]
  ): ConsolidationFetcherThread = {
    val props = TestUtils.createBrokerConfig(nodeId=1)
    val config = KafkaConfig.fromProps(props)
    val leader = mock(classOf[LeaderEndPoint])
    when(leader.brokerEndPoint()).thenReturn(new BrokerEndPoint(0, "localhost", 9092))
    new ConsolidationFetcherThread(
      "consolidation-fetcher-test",
      leader,
      config,
      failedPartitions,
      replicaManager,
      QuotaFactory.UNBOUNDED_QUOTA,
      "[ConsolidationFetcherTest] ",
      consolidationMetrics
    )
  }

  private def mockReplicaManager(
    partition: Partition,
    inklessMetadataView: InklessMetadataView = null
  ): ReplicaManager = {
    val replicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.getPartitionOrException(any[TopicPartition])).thenReturn(partition)
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)
    val view = if (inklessMetadataView != null) inklessMetadataView else {
      val v = mock(classOf[InklessMetadataView])
      when(v.getClassicToDisklessStartOffset(any[TopicPartition]))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      v
    }
    when(replicaManager.inklessMetadataView()).thenReturn(view)
    when(replicaManager.classicToDisklessStartOffset(any[TopicPartition]))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    when(replicaManager.replicaFetcherManager).thenReturn(mock(classOf[ReplicaFetcherManager]))
    replicaManager
  }

  private def mockPartitionWithLog(
    logEndOffset: Long,
    highestOffsetInRemoteStorage: Long,
    localLogStartOffset: Long = 0L,
    appendedValidBytes: Int = 0
  ): Partition = {
    val log = mock(classOf[UnifiedLog])
    when(log.logEndOffset).thenReturn(logEndOffset)
    when(log.highestOffsetInRemoteStorage()).thenReturn(highestOffsetInRemoteStorage)
    when(log.localLogStartOffset()).thenReturn(localLogStartOffset)
    when(log.maybeUpdateHighWatermark(anyLong())).thenReturn(Optional.empty)

    val appendInfo = mock(classOf[LogAppendInfo])
    when(appendInfo.validBytes).thenReturn(appendedValidBytes)
    when(appendInfo.maxTimestamp()).thenReturn(org.apache.kafka.common.record.internal.RecordBatch.NO_TIMESTAMP)
    val partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any[MemoryRecords], any[Boolean], any[Int]))
      .thenReturn(Some(appendInfo))
    partition
  }

  private def partitionWithEpochCache(
    logEndOffset: Long,
    logStartOffset: Long,
    cache: LeaderEpochFileCache
  ): Partition = {
    val partition = mockPartitionWithLog(logEndOffset, highestOffsetInRemoteStorage = -1L)
    val log = partition.localLogOrException
    when(log.logStartOffset).thenReturn(logStartOffset)
    when(log.leaderEpochCache).thenReturn(cache)
    doAnswer(invocation => {
      cache.assign(invocation.getArgument[Int](0), invocation.getArgument[Long](1))
      null
    }).when(log).assignEpochStartOffset(anyInt(), anyLong())
    partition
  }

  private def partitionWithRealLog(log: UnifiedLog): Partition = {
    val partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    doAnswer(invocation => {
      val records = invocation.getArgument[MemoryRecords](0)
      val leaderEpoch = invocation.getArgument[Int](2)
      Some(log.appendAsFollower(records, leaderEpoch))
    }).when(partition).appendRecordsToFollowerOrFutureReplica(any[MemoryRecords], any[Boolean], any[Int])
    partition
  }

  private def epochCache(entries: EpochEntry*): LeaderEpochFileCache = {
    val cache = new LeaderEpochFileCache(
      topicPartition,
      new LeaderEpochCheckpointFile(TestUtils.tempFile(), new LogDirFailureChannel(1)),
      new MockTime().scheduler
    )
    entries.foreach(entry => cache.assign(entry.epoch, entry.startOffset))
    cache
  }

  // Partition whose follower append rejects the block as larger than segment.bytes, as UnifiedLog does
  // when a single batch exceeds segment.bytes. logEndOffset matches the fetch offset so the append is
  // reached (ReplicaFetcherThread.processPartitionData asserts offset == logEndOffset first).
  private def mockPartitionAppendTooLarge(logEndOffset: Long, segmentSize: Int): Partition = {
    val config = mock(classOf[org.apache.kafka.storage.internals.log.LogConfig])
    when(config.segmentSize()).thenReturn(segmentSize)
    val log = mock(classOf[UnifiedLog])
    when(log.logEndOffset).thenReturn(logEndOffset)
    when(log.config()).thenReturn(config)

    val partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any[MemoryRecords], any[Boolean], any[Int]))
      .thenThrow(new RecordBatchTooLargeException("batch size 3000 exceeds segment size 2000"))
    partition
  }

  private def buildPartitionData(highWatermark: Long): FetchResponseData.PartitionData = {
    val records = MemoryRecords.withRecords(Compression.NONE,
      new SimpleRecord(1000, "foo".getBytes(StandardCharsets.UTF_8)))
    new FetchResponseData.PartitionData()
      .setPartitionIndex(topicPartition.partition)
      .setRecords(records)
      .setHighWatermark(highWatermark)
      .setLogStartOffset(0)
  }

  private def recordsWithEpoch(baseOffset: Long, epoch: Int, value: String): MemoryRecords =
    MemoryRecords.withRecords(baseOffset, Compression.NONE, epoch,
      new SimpleRecord(1000, value.getBytes(StandardCharsets.UTF_8)))

  private def partitionDataWith(
    records: BaseRecords,
    highWatermark: Long = 10L,
    logStartOffset: Long = 0L
  ): FetchResponseData.PartitionData =
    new FetchResponseData.PartitionData()
      .setPartitionIndex(topicPartition.partition)
      .setRecords(records)
      .setHighWatermark(highWatermark)
      .setLogStartOffset(logStartOffset)

  // Capture the records actually appended to the local log and return each batch's leader epoch.
  private def appendedBatchEpochs(partition: Partition): List[Int] = {
    val captor = ArgumentCaptor.forClass(classOf[MemoryRecords])
    verify(partition).appendRecordsToFollowerOrFutureReplica(captor.capture(), any[Boolean], any[Int])
    captor.getValue.batches().asScala.map(_.partitionLeaderEpoch).toList
  }

  @Test
  def testStampsDisklessLeaderEpochOnConcatenatedRecords(): Unit = {
    val disklessLeaderEpoch = 7
    val partition = mockPartitionWithLog(logEndOffset = 0L, highestOffsetInRemoteStorage = -1L)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.disklessLeaderEpoch(any[TopicPartition])).thenReturn(disklessLeaderEpoch)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    val records = new ConcatenatedRecords(java.util.List.of(
      recordsWithEpoch(0L, 0, "a"),
      recordsWithEpoch(1L, 0, "b")
    ))

    thread.processPartitionData(topicPartition, 0L, Int.MaxValue, partitionDataWith(records))

    assertEquals(List(disklessLeaderEpoch, disklessLeaderEpoch), appendedBatchEpochs(partition))
  }

  @Test
  def testStampsDisklessLeaderEpochOnMemoryRecords(): Unit = {
    val disklessLeaderEpoch = 7
    val partition = mockPartitionWithLog(logEndOffset = 0L, highestOffsetInRemoteStorage = -1L)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.disklessLeaderEpoch(any[TopicPartition])).thenReturn(disklessLeaderEpoch)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 0L, Int.MaxValue, partitionDataWith(recordsWithEpoch(0L, 0, "a")))

    assertEquals(List(disklessLeaderEpoch), appendedBatchEpochs(partition))
  }

  @Test
  def testBornDisklessLeavesEpochUntouched(): Unit = {
    val partition = mockPartitionWithLog(logEndOffset = 0L, highestOffsetInRemoteStorage = -1L)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.disklessLeaderEpoch(any[TopicPartition]))
      .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 0L, Int.MaxValue, partitionDataWith(recordsWithEpoch(0L, 0, "a")))

    // The guard short-circuits: had stamping run with E_d == -1 it would have written -1, not left 0.
    assertEquals(List(0), appendedBatchEpochs(partition))
  }

  @Test
  def testRepairsDamagedBornDisklessEpochCache(): Unit = {
    val logStartOffset = 5L
    val cache = epochCache(new EpochEntry(0, 10L))
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = logStartOffset, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(0, logStartOffset)), cache.epochEntries)
    assertEquals(OptionalInt.of(0), cache.epochForOffset(6L))
  }

  @Test
  def testRepairsStaleBornDisklessEpochCache(): Unit = {
    val logStartOffset = 5L
    val cache = epochCache(new EpochEntry(0, logStartOffset), new EpochEntry(4, 10L))
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = logStartOffset, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(0, logStartOffset)), cache.epochEntries)
  }

  @Test
  def testDoesNotRepairSwitchedPartitionWithDisklessLeaderEpoch(): Unit = {
    val seal = 10L
    val cache = epochCache(new EpochEntry(2, 0L), new EpochEntry(4, 10L))
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = 5L, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.classicToDisklessStartOffset(topicPartition)).thenReturn(seal)
    when(replicaManager.disklessLeaderEpoch(topicPartition)).thenReturn(7)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(2, 0L), new EpochEntry(4, 10L)), cache.epochEntries)
    assertEquals(List(7), appendedBatchEpochs(partition))
  }

  @Test
  def testDoesNotRepairSwitchedPartitionWithoutDisklessLeaderEpoch(): Unit = {
    val seal = 10L
    val cache = epochCache(new EpochEntry(2, 0L), new EpochEntry(4, 10L))
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = 5L, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.classicToDisklessStartOffset(topicPartition)).thenReturn(seal)
    when(replicaManager.disklessLeaderEpoch(topicPartition))
      .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(2, 0L), new EpochEntry(4, 10L)), cache.epochEntries)
    assertEquals(List(0), appendedBatchEpochs(partition))
  }

  @Test
  def testDoesNotRepairPendingSwitchPartition(): Unit = {
    val cache = epochCache(new EpochEntry(2, 0L), new EpochEntry(4, 10L))
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = 5L, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.classicToDisklessStartOffset(topicPartition))
      .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(2, 0L), new EpochEntry(4, 10L)), cache.epochEntries)
  }

  @Test
  def testLeavesHealthyBornDisklessEpochCacheUntouched(): Unit = {
    val logStartOffset = 5L
    Seq(logStartOffset, 0L).foreach { cacheStartOffset =>
      val cache = epochCache(new EpochEntry(0, cacheStartOffset))
      val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = logStartOffset, cache = cache)
      val replicaManager = mockReplicaManager(partition)
      val thread = createConsolidationFetcherThread(replicaManager, None)

      thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
        partitionDataWith(recordsWithEpoch(10L, 0, "a")))

      assertEquals(util.List.of(new EpochEntry(0, cacheStartOffset)), cache.epochEntries)
    }
  }

  @Test
  def testRepairsEmptyBornDisklessEpochCache(): Unit = {
    val logStartOffset = 5L
    val cache = epochCache()
    val partition = partitionWithEpochCache(logEndOffset = 10L, logStartOffset = logStartOffset, cache = cache)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 10L, Int.MaxValue,
      partitionDataWith(recordsWithEpoch(10L, 0, "a")))

    assertEquals(util.List.of(new EpochEntry(0, logStartOffset)), cache.epochEntries)
  }

  private def createLog(logDir: File, segmentBytes: Int, brokerTopicStats: BrokerTopicStats, time: MockTime): UnifiedLog = {
    val logProps = new Properties()
    logProps.put(LogConfig.INTERNAL_SEGMENT_BYTES_CONFIG, segmentBytes: Integer)
    logProps.put(TopicConfig.INDEX_INTERVAL_BYTES_CONFIG, 1: Integer)
    UnifiedLog.create(
      logDir,
      new LogConfig(logProps),
      0L,
      0L,
      time.scheduler,
      brokerTopicStats,
      time,
      5 * 60 * 1000,
      new ProducerStateManagerConfig(TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT, false),
      TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT,
      new LogDirFailureChannel(10),
      true,
      Optional.empty[Uuid]()
    )
  }

  @Test
  def testRepairsTierStateRebuiltBornDisklessEpochCacheWithRealLog(): Unit = {
    val logStartOffset = 5L
    val tempDir = TestUtils.tempDir()
    val logDir = TestUtils.randomPartitionLogDir(tempDir)
    val brokerTopicStats = new BrokerTopicStats
    val mockTime = new MockTime()
    val log = createLog(logDir, segmentBytes = 1024, brokerTopicStats, mockTime)

    try {
      log.truncateFullyAndStartAt(20L, Optional.of(java.lang.Long.valueOf(logStartOffset)))
      log.leaderEpochCache.assign(util.List.of(new EpochEntry(0, 10L)))

      val partition = partitionWithRealLog(log)
      val replicaManager = mockReplicaManager(partition)
      val thread = createConsolidationFetcherThread(replicaManager, None)
      val fetchOffset = log.logEndOffset

      thread.processPartitionData(
        topicPartition,
        fetchOffset,
        Int.MaxValue,
        partitionDataWith(
          recordsWithEpoch(baseOffset = fetchOffset, epoch = 0, value = "a"),
          highWatermark = fetchOffset + 1,
          logStartOffset = logStartOffset
        )
      )

      assertEquals(util.List.of(new EpochEntry(0, logStartOffset)), log.leaderEpochCache.epochEntries)
    } finally {
      Utils.closeQuietly(log, "UnifiedLog")
      brokerTopicStats.close()
      Utils.delete(tempDir)
    }
  }

  /**
   * Scenario: a partition switched classic->diskless at seal offset 100 with a diskless leader epoch
   * E_d=5 captured at the switch. After a leader failover this follower still has a STALE classic tail past the seal:
   * its local log runs to LEO 130 and its latest local epoch is a classic epoch (2 < E_d). The
   * diskless region [100, ...) on the (new) diskless leader is authoritative, so the follower must
   * truncate its divergent tail back to the seal.
   */
  @Test
  def testFollowerTruncatesStaleClassicTailToSealAfterFailover(): Unit = {
    val seal = 100L
    val disklessLeaderEpoch = 5
    val staleClassicEpoch = 2
    val divergentLeo = 130L

    val log = mock(classOf[UnifiedLog])
    when(log.latestEpoch).thenReturn(Optional.of(Int.box(staleClassicEpoch)))
    when(log.logStartOffset).thenReturn(0L)
    when(log.logEndOffset).thenReturn(divergentLeo)
    when(log.endOffsetForEpoch(staleClassicEpoch))
      .thenReturn(Optional.of(new OffsetAndEpoch(divergentLeo, staleClassicEpoch)))

    val partition = mock(classOf[Partition])

    // Deep stubs so the truncation-complete callback (replicaAlterLogDirsManager.markPartitionsForTruncation,
    // a kafka.server-private member we cannot reference from here) is auto-stubbed to a no-op.
    val replicaManager = mock(classOf[ReplicaManager], RETURNS_DEEP_STUBS)
    when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
    when(replicaManager.getPartitionOrException(topicPartition)).thenReturn(partition)
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)
    // Committed metadata for the switched partition: seal at 100, captured diskless epoch E_d=5.
    when(replicaManager.classicToDisklessStartOffset(topicPartition)).thenReturn(seal)
    when(replicaManager.disklessLeaderEpoch(topicPartition)).thenReturn(disklessLeaderEpoch)

    // Real diskless leader endpoint backing OffsetsForLeaderEpoch for the consolidating follower.
    val fetchHandler = mock(classOf[FetchHandler])
    val fetchOffsetHandler = mock(classOf[FetchOffsetHandler])
    val job = mock(classOf[FetchOffsetHandler.Job])
    when(fetchOffsetHandler.createJob()).thenReturn(job)
    when(job.mustHandle(topicPartition.topic())).thenReturn(true)
    doNothing().when(job).start()

    val brokerEndPoint = new BrokerEndPoint(0, "localhost", 9092)
    // Quota "exceeded" so the post-truncation fetch round (buildFetch) is a no-op and the test stays
    // focused on truncation.
    val endpointQuota = mock(classOf[ReplicaQuota])
    when(endpointQuota.isQuotaExceeded).thenReturn(true)

    val props = TestUtils.createBrokerConfig(nodeId = 1)
    props.put("replica.fetch.backoff.ms", "1")
    val config = KafkaConfig.fromProps(props)

    val endpoint = new DisklessLeaderEndPoint(
      brokerEndPoint,
      fetchHandler,
      fetchOffsetHandler,
      replicaManager,
      config,
      endpointQuota,
      () => MetadataVersion.LATEST_PRODUCTION,
      () => 1L
    )

    val thread = new ConsolidationFetcherThread(
      "consolidation-fetcher-truncation-test",
      endpoint,
      config,
      failedPartitions,
      replicaManager,
      QuotaFactory.UNBOUNDED_QUOTA,
      "[ConsolidationFetcherTruncationTest] ",
      None
    )

    // Follower joins the consolidation fetcher in the Truncating phase (isTruncationOnFetchSupported=false).
    thread.addPartitions(Map(
      topicPartition -> InitialFetchState(None, brokerEndPoint, currentLeaderEpoch = 8, initOffset = divergentLeo)
    ))

    thread.doWork()

    // The stale tail [seal, LEO) is truncated away: the follower truncates back to the committed seal.
    verify(partition).truncateTo(seal, isFuture = false)
  }

  private def runConsolidationFetchWithRealLog(
    fetchResultError: Errors,
    fetchResultHighWatermark: Long,
    primaryLatestOffset: Long,
    primaryEarliestOffset: Long = 0L
  ): Unit = {
    val topicId = Uuid.randomUuid()
    val topicIdPartition = new TopicIdPartition(topicId, topicPartition)
    val tempDir = TestUtils.tempDir()
    val logDir = TestUtils.randomPartitionLogDir(tempDir)
    val brokerTopicStats = new BrokerTopicStats
    val mockTime = new MockTime()
    val log = createLog(logDir, segmentBytes = 64 * 1024, brokerTopicStats, mockTime)

    try {
      // Populate local log with offsets 0..9 and advance local high watermark to 10.
      val initialRecords = MemoryRecords.withRecords(
        0L, Compression.NONE, 0,
        (0 until 10).map(i => new SimpleRecord(1000L + i, s"val-$i".getBytes(StandardCharsets.UTF_8))): _*
      )
      log.appendAsFollower(initialRecords, 0)
      log.updateHighWatermark(10L)
      assertEquals(10L, log.logEndOffset)
      assertEquals(10L, log.highWatermark)

      val partition = partitionWithRealLog(log)
      when(partition.topicPartition).thenReturn(topicPartition)
      doAnswer { invocation =>
        log.truncateTo(invocation.getArgument[Long](0))
        null
      }.when(partition).truncateTo(anyLong(), any[Boolean])

      val replicaManager = mock(classOf[ReplicaManager], RETURNS_DEEP_STUBS)
      when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
      when(replicaManager.getPartitionOrException(topicPartition)).thenReturn(partition)
      when(replicaManager.getPartitionOrError(topicPartition)).thenReturn(Right(partition))
      when(replicaManager.brokerTopicStats).thenReturn(brokerTopicStats)
      when(replicaManager.crossTierEarliestOffset(topicPartition)).thenReturn(OptionalLong.empty())
      when(replicaManager.classicToDisklessStartOffset(topicPartition))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      when(replicaManager.disklessLeaderEpoch(topicPartition))
        .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
      when(replicaManager.hasReadableRemoteLogCoverage(any(), anyLong()))
        .thenReturn(Optional.of(java.lang.Boolean.FALSE))
      when(replicaManager.consolidationRemotePrefixGeneration(any())).thenReturn(0L)

      val purgatory = mock(classOf[DelayedOperationPurgatory[DelayedConsolidationFetch]])
      when(purgatory.tryCompleteElseWatch(any(), any())).thenAnswer { invocation =>
        invocation.getArgument(0, classOf[DelayedConsolidationFetch]).forceComplete()
      }
      when(replicaManager.delayedConsolidationFetchPurgatory).thenReturn(purgatory)

      val fetchHandler = mock(classOf[FetchHandler])
      val fetchData = new FetchPartitionData(
        fetchResultError,
        fetchResultHighWatermark,
        0L,
        MemoryRecords.EMPTY,
        Optional.empty(),
        OptionalLong.empty(),
        Optional.empty(),
        OptionalInt.empty(),
        false
      )
      when(fetchHandler.handle(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(util.Map.of(topicIdPartition, fetchData)))

      val fetchOffsetHandler = mock(classOf[FetchOffsetHandler])
      when(fetchOffsetHandler.createJob()).thenAnswer { _ =>
        val job = mock(classOf[FetchOffsetHandler.Job])
        when(job.mustHandle(topicPartition.topic())).thenReturn(true)
        doNothing().when(job).start()
        when(job.add(any[TopicPartition], any())).thenAnswer { invocation =>
          val req = invocation.getArgument[org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition](1)
          val offset =
            if (req.timestamp == ListOffsetsRequest.EARLIEST_TIMESTAMP) primaryEarliestOffset
            else primaryLatestOffset
          CompletableFuture.completedFuture(new FileRecordsOrError(
            Optional.empty(),
            Optional.of(new TimestampAndOffset(0L, offset, Optional.of(0)))
          ))
        }
        job
      }

      val brokerEndPoint = new BrokerEndPoint(0, "localhost", 9092)
      val props = TestUtils.createBrokerConfig(nodeId = 1)
      props.put("replica.fetch.backoff.ms", "1")
      val config = KafkaConfig.fromProps(props)

      val endpoint = new DisklessLeaderEndPoint(
        brokerEndPoint,
        fetchHandler,
        fetchOffsetHandler,
        replicaManager,
        config,
        QuotaFactory.UNBOUNDED_QUOTA,
        () => MetadataVersion.LATEST_PRODUCTION,
        () => 1L
      )

      val thread = new ConsolidationFetcherThread(
        "consolidation-fetcher-standby-protection-test",
        endpoint,
        config,
        failedPartitions,
        replicaManager,
        QuotaFactory.UNBOUNDED_QUOTA,
        "[ConsolidationFetcherStandbyProtectionTest] ",
        None
      )

      thread.addPartitions(Map(
        topicPartition -> InitialFetchState(Some(topicId), brokerEndPoint, currentLeaderEpoch = 0, initOffset = 10L)
      ))

      // First pass resolves initial TRUNCATING (no-op truncate at LEO=10) and executes fetch().
      thread.doWork()
      assertEquals(10L, log.logEndOffset)
      assertEquals(10L, log.highWatermark)
      clearInvocations(partition)

      // Second pass runs fetch() again after error handling without truncating.
      thread.doWork()

      verify(fetchHandler, atLeastOnce()).handle(any(), any())
      verify(partition, never()).truncateTo(anyLong(), any[Boolean])
      assertEquals(10L, log.logEndOffset)
      assertEquals(10L, log.highWatermark)
    } finally {
      Utils.closeQuietly(log, "UnifiedLog")
      brokerTopicStats.close()
      Utils.delete(tempDir)
    }
  }

  @Test
  def testConsolidationDoesNotTruncateOrRegressHighWatermarkOnKafkaStorageError(): Unit = {
    // Primary confirmation failure or a full concurrency limiter returns retriable `KAFKA_STORAGE_ERROR`.
    // The consolidation fetcher retries with backoff without truncating the local log or regressing HW.
    runConsolidationFetchWithRealLog(
      fetchResultError = Errors.KAFKA_STORAGE_ERROR,
      fetchResultHighWatermark = -1L,
      primaryLatestOffset = 15L
    )
  }

  @Test
  def testConsolidationDoesNotTruncateOrRegressHighWatermarkWhenPrimaryListOffsetsIsAhead(): Unit = {
    // Even if `OFFSET_OUT_OF_RANGE` reaches `handleOutOfRangeError` while the read pool lags behind local LEO,
    // `listOffsets` reads from the primary (15 >= local LEO 10), so the local log doesn't truncate and HW stays at 10.
    runConsolidationFetchWithRealLog(
      fetchResultError = Errors.OFFSET_OUT_OF_RANGE,
      fetchResultHighWatermark = 5L,
      primaryLatestOffset = 15L
    )
  }

  @Test
  def testLaggingLeaderResetsToCrossTierEarliestAfterDeleteRecordsPastSeal(): Unit = {
    // DeleteRecords(150) on a leader whose local high watermark is 120 leaves the local log at
    // [120, 120), past the seal at 100. The WAL start and the cross-tier earliest are at 150.
    val seal = 100L
    val localEnd = 120L
    val earliest = 150L
    val disklessHighWatermark = 200L
    val topicId = Uuid.randomUuid()

    val logConfig = mock(classOf[LogConfig])
    when(logConfig.segmentSize()).thenReturn(Int.MaxValue)
    when(logConfig.maxMessageSize()).thenReturn(1024 * 1024)
    val log = mock(classOf[UnifiedLog])
    when(log.config()).thenReturn(logConfig)
    when(log.latestEpoch).thenReturn(Optional.empty[Integer]())
    when(log.logStartOffset).thenReturn(localEnd)
    when(log.logEndOffset).thenReturn(localEnd)
    when(log.remoteLogEnabled()).thenReturn(true)
    val partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)

    // Deep stubs cover `replicaAlterLogDirsManager`, which is `private[server]`, so this package can't stub it.
    val replicaManager = mock(classOf[ReplicaManager], RETURNS_DEEP_STUBS)
    when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
    when(replicaManager.localLog(topicPartition)).thenReturn(Some(log))
    when(replicaManager.getPartitionOrException(topicPartition)).thenReturn(partition)
    when(replicaManager.getPartitionOrError(topicPartition)).thenReturn(Right(partition))
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)
    when(replicaManager.classicToDisklessStartOffset(topicPartition)).thenReturn(seal)
    when(replicaManager.disklessLeaderEpoch(topicPartition)).thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    when(replicaManager.crossTierEarliestOffset(topicPartition)).thenReturn(OptionalLong.of(earliest))
    when(replicaManager.consolidationRemotePrefixGeneration(topicPartition)).thenReturn(0L)
    val purgatory = mock(classOf[DelayedOperationPurgatory[DelayedConsolidationFetch]])
    when(purgatory.tryCompleteElseWatch(any(), any())).thenAnswer { invocation =>
      invocation.getArgument(0, classOf[DelayedConsolidationFetch]).forceComplete()
    }
    when(replicaManager.delayedConsolidationFetchPurgatory).thenReturn(purgatory)

    val fetchHandler = mock(classOf[FetchHandler])
    val outOfRange = new FetchPartitionData(
      Errors.OFFSET_OUT_OF_RANGE,
      disklessHighWatermark,
      earliest,
      MemoryRecords.EMPTY,
      Optional.empty(),
      OptionalLong.empty(),
      Optional.empty(),
      OptionalInt.empty(),
      false
    )
    when(fetchHandler.handle(any(), any())).thenReturn(CompletableFuture.completedFuture(
      Map(new TopicIdPartition(topicId, topicPartition) -> outOfRange).asJava))

    val fetchOffsetHandler = mock(classOf[FetchOffsetHandler])
    val job = mock(classOf[FetchOffsetHandler.Job])
    when(fetchOffsetHandler.createJob()).thenReturn(job)
    when(job.mustHandle(topicPartition.topic())).thenReturn(true)
    doNothing().when(job).start()
    when(job.add(any[TopicPartition], any[ListOffsetsPartition])).thenAnswer { invocation =>
      val offset =
        if (invocation.getArgument[ListOffsetsPartition](1).timestamp == ListOffsetsRequest.EARLIEST_TIMESTAMP) earliest
        else disklessHighWatermark
      CompletableFuture.completedFuture(new FileRecordsOrError(
        Optional.empty(), Optional.of(new TimestampAndOffset(-1L, offset, Optional.empty[Integer]()))))
    }

    val brokerEndPoint = new BrokerEndPoint(0, "localhost", 9092)
    val props = TestUtils.createBrokerConfig(nodeId = 1)
    props.put("replica.fetch.backoff.ms", "1")
    val config = KafkaConfig.fromProps(props)
    val endpoint = new DisklessLeaderEndPoint(
      brokerEndPoint,
      fetchHandler,
      fetchOffsetHandler,
      replicaManager,
      config,
      QuotaFactory.UNBOUNDED_QUOTA,
      () => MetadataVersion.LATEST_PRODUCTION,
      () => 1L
    )
    val thread = new ConsolidationFetcherThread(
      "consolidation-fetcher-delete-records-test",
      endpoint,
      config,
      failedPartitions,
      replicaManager,
      QuotaFactory.UNBOUNDED_QUOTA,
      "[ConsolidationFetcherDeleteRecordsTest] ",
      None
    )
    thread.addPartitions(Map(
      topicPartition -> InitialFetchState(Some(topicId), brokerEndPoint, currentLeaderEpoch = 0, initOffset = localEnd)
    ))

    thread.doWork()

    verify(partition).truncateFullyAndStartAt(earliest, isFuture = false)
  }

  @Test
  def testMetricsUpdatedOnProcessPartitionData(): Unit = {
    val disklessLEO = 100L
    val localLEO = 80L
    val remoteOffset = 60L
    val localLogStart = 10L

    val partition = mockPartitionWithLog(localLEO, remoteOffset, localLogStart)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    metrics.registerPartition(topicPartition)

    thread.processPartitionData(topicPartition, localLEO, Int.MaxValue, buildPartitionData(disklessLEO))

    assertEquals(40L, findGaugeValue("ConsolidationTotalLag", topicPartition))
    assertEquals(20L, findGaugeValue("ConsolidationLocalLag", topicPartition))
    assertEquals(50L, findGaugeValue("ConsolidationDeletableMessages", topicPartition))
  }

  @Test
  def testTracksFetcherLagWithoutRegisteringConsumerLag(): Unit = {
    val partition = mockPartitionWithLog(80L, 60L)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    val lagMetrics = thread.fetcherLagStats.getAndMaybePut(topicPartition)
    lagMetrics.lag = 42L

    assertEquals(42L, thread.fetcherLagStats.stats.get(topicPartition).lag)
    assertFalse(
      KafkaYammerMetrics.defaultRegistry.allMetrics.asScala.keys.exists { metricName =>
        metricName.getGroup == "kafka.server" &&
          metricName.getType == "FetcherLagMetrics" &&
          metricName.getName == FetcherMetrics.ConsumerLag
      },
      "ConsolidationFetcherThread must not register the generic FetcherLagMetrics.ConsumerLag JMX gauge")
  }

  @Test
  def testRecordsConsolidationFetchBytesInAndSkipsReplicationBytesIn(): Unit = {
    val validBytes = 512
    val partition = mockPartitionWithLog(logEndOffset = 80L, highestOffsetInRemoteStorage = 60L,
      appendedValidBytes = validBytes)
    val replicaManager = mockReplicaManager(partition)
    val brokerTopicStats = replicaManager.brokerTopicStats
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 80L, Int.MaxValue, buildPartitionData(100L))

    verify(replicaManager).recordConsolidationFetchBytesIn(validBytes.toLong)
    // Consolidation throughput must not leak into the inter-broker ReplicationBytesInPerSec meter.
    assertEquals(0L, brokerTopicStats.allTopicsStats.replicationBytesInRate().get.count())
  }

  @Test
  def testDoesNotRecordConsolidationFetchBytesInWhenNoValidBytes(): Unit = {
    val partition = mockPartitionWithLog(logEndOffset = 80L, highestOffsetInRemoteStorage = 60L,
      appendedValidBytes = 0)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 80L, Int.MaxValue, buildPartitionData(100L))

    verify(replicaManager, never()).recordConsolidationFetchBytesIn(anyLong())
  }

  @Test
  def testRemoteLagSkippedWhenRemoteStorageNotActive(): Unit = {
    val disklessLEO = 100L
    val localLEO = 80L
    val remoteOffset = -1L

    val partition = mockPartitionWithLog(localLEO, remoteOffset)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    metrics.registerPartition(topicPartition)

    thread.processPartitionData(topicPartition, localLEO, Int.MaxValue, buildPartitionData(disklessLEO))

    assertEquals(20L, findGaugeValue("ConsolidationLocalLag", topicPartition))
    assertEquals(0L, findGaugeValue("ConsolidationTotalLag", topicPartition))
    assertEquals(0L, findGaugeValue("ConsolidationDeletableMessages", topicPartition))
  }

  @Test
  def testLagMetricsClampedToZeroWhenLocalAheadOfDiskless(): Unit = {
    val disklessLEO = 50L
    val localLEO = 60L
    val remoteOffset = 70L
    val localLogStart = 0L

    val partition = mockPartitionWithLog(localLEO, remoteOffset, localLogStart)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    metrics.registerPartition(topicPartition)

    thread.processPartitionData(topicPartition, localLEO, Int.MaxValue, buildPartitionData(disklessLEO))

    assertEquals(0L, findGaugeValue("ConsolidationTotalLag", topicPartition))
    assertEquals(0L, findGaugeValue("ConsolidationLocalLag", topicPartition))
    assertEquals(70L, findGaugeValue("ConsolidationDeletableMessages", topicPartition))
  }

  @Test
  def testNoMetricsRegisteredWhenConsolidationMetricsIsNone(): Unit = {
    val partition = mockPartitionWithLog(80L, 60L)
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    thread.processPartitionData(topicPartition, 80L, Int.MaxValue, buildPartitionData(100L))

    assertNull(findGaugeOrNull("ConsolidationTotalLag", topicPartition))
    assertNull(findGaugeOrNull("ConsolidationLocalLag", topicPartition))
    assertNull(findGaugeOrNull("ConsolidationDeletableMessages", topicPartition))
  }

  @Test
  def testOversizedBatchRethrownAsRetriableAndCounted(): Unit = {
    val fetchOffset = 50L
    val segmentSize = 2000
    val partition = mockPartitionAppendTooLarge(fetchOffset, segmentSize)
    val log = partition.localLogOrException
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    metrics.registerPartition(topicPartition)

    // RecordBatchTooLargeException from the append is converted to ConsolidationSegmentOverflowException,
    // which extends InvalidRecordException so AbstractFetcherThread treats it as a soft, retriable
    // per-partition error (parked + backoff) rather than a hard failure.
    val ex = assertThrows(classOf[ConsolidationSegmentOverflowException],
      () => thread.processPartitionData(topicPartition, fetchOffset, Int.MaxValue, buildPartitionData(100L)))
    assertInstanceOf(classOf[InvalidRecordException], ex)
    assertInstanceOf(classOf[RecordBatchTooLargeException], ex.getCause)

    assertEquals(1L, findGaugeValue("ConsolidationOversizedBatch", topicPartition))
  }

  @Test
  def testOversizedBatchCounterIncrementsPerRetry(): Unit = {
    val fetchOffset = 50L
    val partition = mockPartitionAppendTooLarge(fetchOffset, segmentSize = 2000)
    val log = partition.localLogOrException
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))

    metrics.registerPartition(topicPartition)

    // Each retry (while segment.bytes stays too small) increments the per-partition counter.
    (1 to 3).foreach { _ =>
      assertThrows(classOf[ConsolidationSegmentOverflowException],
        () => thread.processPartitionData(topicPartition, fetchOffset, Int.MaxValue, buildPartitionData(100L)))
    }

    assertEquals(3L, findGaugeValue("ConsolidationOversizedBatch", topicPartition))
  }

  @Test
  def testOversizedBatchWithoutMetricsStillRethrows(): Unit = {
    val fetchOffset = 50L
    val partition = mockPartitionAppendTooLarge(fetchOffset, segmentSize = 2000)
    val log = partition.localLogOrException
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
    val thread = createConsolidationFetcherThread(replicaManager, None)

    // No ConsolidationMetrics wired: still converts the exception, just no counter.
    assertThrows(classOf[ConsolidationSegmentOverflowException],
      () => thread.processPartitionData(topicPartition, fetchOffset, Int.MaxValue, buildPartitionData(100L)))
    assertNull(findGaugeOrNull("ConsolidationOversizedBatch", topicPartition))
  }

  @Test
  def testBrokerLevelAggregateGauges(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)
    val tp1 = new TopicPartition("topic-a", 1)

    metrics.registerPartition(tp0)
    metrics.registerPartition(tp1)

    metrics.updateTotalLag(tp0, 30L)
    metrics.updateTotalLag(tp1, 50L)
    metrics.updateLocalLag(tp0, 10L)
    metrics.updateLocalLag(tp1, 20L)
    metrics.updateDeletableMessages(tp0, 5L)
    metrics.updateDeletableMessages(tp1, 15L)

    assertEquals(80L, findBrokerGaugeValue("ConsolidationTotalLag"))
    assertEquals(30L, findBrokerGaugeValue("ConsolidationLocalLag"))
    assertEquals(20L, findBrokerGaugeValue("ConsolidationDeletableMessages"))

    metrics.unregisterPartition(tp0)

    assertEquals(50L, findBrokerGaugeValue("ConsolidationTotalLag"))
    assertEquals(20L, findBrokerGaugeValue("ConsolidationLocalLag"))
    assertEquals(15L, findBrokerGaugeValue("ConsolidationDeletableMessages"))
  }

  @Test
  def testOversizedBatchCounterAggregatesAndSurvivesReRegistration(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)
    val tp1 = new TopicPartition("topic-a", 1)

    metrics.registerPartition(tp0)
    metrics.registerPartition(tp1)

    metrics.recordOversizedBatch(tp0)
    metrics.recordOversizedBatch(tp0)
    metrics.recordOversizedBatch(tp1)

    assertEquals(2L, findGaugeValue("ConsolidationOversizedBatch", tp0))
    assertEquals(1L, findGaugeValue("ConsolidationOversizedBatch", tp1))
    assertEquals(3L, findBrokerGaugeValue("ConsolidationOversizedBatch"))

    // Re-registration must not reset the monotonic counter (unlike the lag gauges).
    metrics.registerPartition(tp0)
    assertEquals(2L, findGaugeValue("ConsolidationOversizedBatch", tp0))

    metrics.unregisterPartition(tp0)
    assertEquals(1L, findBrokerGaugeValue("ConsolidationOversizedBatch"))
    assertNull(findGaugeOrNull("ConsolidationOversizedBatch", tp0))
  }

  @Test
  def testTierRebuildRequestCounterAggregatesAndSurvivesReRegistration(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)
    val tp1 = new TopicPartition("topic-a", 1)

    metrics.registerPartition(tp0)
    metrics.registerPartition(tp1)

    metrics.recordTierRebuildRequest(tp0)
    metrics.recordTierRebuildRequest(tp0)
    metrics.recordTierRebuildRequest(tp1)

    assertEquals(2L, findGaugeValue("ConsolidationTierRebuildRequests", tp0))
    assertEquals(3L, findBrokerGaugeValue("ConsolidationTierRebuildRequests"))

    metrics.registerPartition(tp0)
    assertEquals(2L, findGaugeValue("ConsolidationTierRebuildRequests", tp0))

    metrics.unregisterPartition(tp0)
    assertEquals(1L, findBrokerGaugeValue("ConsolidationTierRebuildRequests"))
    assertNull(findGaugeOrNull("ConsolidationTierRebuildRequests", tp0))
  }

  @Test
  def testRemotePrefixUnknownGaugeTracksWaitingPartitions(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)
    val tp1 = new TopicPartition("topic-a", 1)

    metrics.registerPartition(tp0)
    metrics.registerPartition(tp1)
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))

    metrics.setRemotePrefixUnknown(tp0, unknown = true)
    metrics.setRemotePrefixUnknown(tp1, unknown = true)
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", tp0))
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", tp1))
    assertEquals(2L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))

    metrics.setRemotePrefixUnknown(tp0, unknown = false)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", tp0))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))

    metrics.unregisterPartition(tp1)
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))
    assertNull(findGaugeOrNull("ConsolidationRemotePrefixUnknown", tp1))
  }

  @Test
  def testRemotePrefixUnknownGaugeResetsOnReRegistration(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)

    metrics.registerPartition(tp0)
    metrics.setRemotePrefixUnknown(tp0, unknown = true)
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", tp0))

    // Re-registration resets the latch to 0.
    metrics.registerPartition(tp0)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", tp0))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))
  }

  @Test
  def testRemotePrefixUnknownClearDoesNotCreateGauge(): Unit = {
    val tp0 = new TopicPartition("topic-a", 0)

    // become-leader and become-follower pass every local replica through removeFetcherForPartitions.
    // Clearing an unregistered partition leaves the gauge uncreated.
    metrics.setRemotePrefixUnknown(tp0, unknown = false)
    assertNull(findGaugeOrNull("ConsolidationRemotePrefixUnknown", tp0))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))
  }

  @Test
  def testRemoveFetcherForPartitionsClearsRemotePrefixUnknownWithoutUnregistering(): Unit = {
    metrics.registerPartition(topicPartition)
    metrics.updateTotalLag(topicPartition, 30L)
    metrics.setRemotePrefixUnknown(topicPartition, unknown = true)
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))
    assertEquals(30L, findGaugeValue("ConsolidationTotalLag", topicPartition))

    val props = TestUtils.createBrokerConfig(nodeId = 1)
    val config = KafkaConfig.fromProps(props)
    val manager = new ConsolidationFetcherManager(
      config,
      mock(classOf[ReplicaManager]),
      mock(classOf[ReplicationQuotaManager]),
      mock(classOf[FetchHandler]),
      mock(classOf[FetchOffsetHandler]),
      Some(metrics)
    )
    try {
      manager.removeFetcherForPartitions(Set(topicPartition))
      assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))
      // Lag gauges stay registered.
      assertEquals(30L, findGaugeValue("ConsolidationTotalLag", topicPartition))
      assertNotNull(findGaugeOrNull("ConsolidationRemotePrefixUnknown", topicPartition))
    } finally {
      manager.shutdown()
    }
  }

  @Test
  def testRemotePrefixUnknownIgnoresStaleGenerationAfterRemoval(): Unit = {
    metrics.registerPartition(topicPartition)
    val generation = metrics.remotePrefixGeneration(topicPartition)
    metrics.setRemotePrefixUnknown(topicPartition, unknown = true, generation)
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))

    metrics.bumpRemotePrefixGeneration(topicPartition)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))

    metrics.setRemotePrefixUnknown(topicPartition, unknown = true, generation)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRemotePrefixUnknown"))
  }

  @Test
  def testUnregisterKeepsRemotePrefixGenerationMonotonic(): Unit = {
    metrics.registerPartition(topicPartition)
    val first = metrics.remotePrefixGeneration(topicPartition)
    assertEquals(1L, first)
    metrics.setRemotePrefixUnknown(topicPartition, unknown = true, first)
    assertEquals(1L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))

    metrics.unregisterPartition(topicPartition)
    assertNull(findGaugeOrNull("ConsolidationRemotePrefixUnknown", topicPartition))
    assertEquals(2L, metrics.remotePrefixGeneration(topicPartition))
    metrics.setRemotePrefixUnknown(topicPartition, unknown = true, first)
    assertNull(findGaugeOrNull("ConsolidationRemotePrefixUnknown", topicPartition))

    metrics.registerPartition(topicPartition)
    val second = metrics.remotePrefixGeneration(topicPartition)
    assertEquals(3L, second)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))
    metrics.setRemotePrefixUnknown(topicPartition, unknown = true, first)
    assertEquals(0L, findGaugeValue("ConsolidationRemotePrefixUnknown", topicPartition))
  }

  @Test
  def testNeverFetchesFromLastTieredOffsetEvenWhenEnabled(): Unit = {
    val props = TestUtils.createBrokerConfig(nodeId = 1)
    props.put(ReplicationConfigs.FOLLOWER_FETCH_LAST_TIERED_OFFSET_ENABLE_CONFIG, "true")
    val config = KafkaConfig.fromProps(props)
    val leader = mock(classOf[LeaderEndPoint])
    when(leader.brokerEndPoint()).thenReturn(new BrokerEndPoint(0, "localhost", 9092))
    val log = mock(classOf[UnifiedLog])
    when(log.config).thenReturn(LogConfig.fromProps(config.extractLogConfigMap, new Properties()))
    when(log.remoteLogEnabled()).thenReturn(true)
    val replicaManager = mockReplicaManager(mock(classOf[Partition]))
    when(replicaManager.localLog(topicPartition)).thenReturn(Some(log))

    val thread = new ConsolidationFetcherThread("consolidation-fetcher-test", leader, config, failedPartitions,
      replicaManager, QuotaFactory.UNBOUNDED_QUOTA, "[ConsolidationFetcherTest] ")

    assertFalse(thread.shouldFetchFromLastTieredOffset(topicPartition, leaderEndOffset = 100L, replicaEndOffset = 0L))
  }

  @Test
  def testKafkaStorageErrorInFetchResponseLogsWarnWithoutKafkaStorageException(): Unit = {
    val props = TestUtils.createBrokerConfig(nodeId = 1)
    val config = KafkaConfig.fromProps(props)
    val leader = mock(classOf[LeaderEndPoint])
    when(leader.brokerEndPoint()).thenReturn(new BrokerEndPoint(0, "localhost", 9092))
    when(leader.isTruncationOnFetchSupported).thenReturn(true)
    val partition = mock(classOf[Partition])
    val log = mock(classOf[UnifiedLog])
    when(log.latestEpoch).thenReturn(Optional.of(Int.box(0)))
    when(partition.localLogOrException).thenReturn(log)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.getPartitionOrException(any[TopicPartition]())).thenReturn(partition)
    when(replicaManager.localLogOrException(any())).thenReturn(log)

    val thread = new ConsolidationFetcherThread("consolidation-fetcher-test", leader, config, failedPartitions,
      replicaManager, QuotaFactory.UNBOUNDED_QUOTA, "[ConsolidationFetcherTest] ")

    val tp1 = new TopicPartition("test-topic", 0)
    val tp2 = new TopicPartition("test-topic", 1)

    val fetchMap = new util.LinkedHashMap[TopicPartition, FetchRequest.PartitionData]()
    val respMap = new util.HashMap[TopicPartition, FetchResponseData.PartitionData]()
    Seq(tp1, tp2).foreach { tp =>
      thread.addPartitions(Map(tp -> InitialFetchState(Some(Uuid.randomUuid()), new BrokerEndPoint(0, "localhost", 9092), 0, 0L)))
      fetchMap.put(tp, new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 1024, Optional.of(0)))
      respMap.put(tp, new FetchResponseData.PartitionData()
        .setPartitionIndex(tp.partition())
        .setErrorCode(Errors.KAFKA_STORAGE_ERROR.code()))
    }
    val fetchBuilder = FetchRequest.Builder.forReplica(12, 1, 0L, 0, 0, fetchMap)
    when(leader.buildFetch(any())).thenReturn(
      new ResultWithPartitions(Optional.of(new ReplicaFetch(fetchMap, fetchBuilder)), util.Set.of[TopicPartition]())
    )
    when(leader.fetch(any())).thenReturn(respMap)

    Using.resource(LogCaptureAppender.createAndRegister(classOf[ConsolidationFetcherThread])) { appender =>
      thread.doWork()

      val events = appender.getEvents.asScala
      assertTrue(events.forall(_.getLevel != "ERROR"), s"Unexpected ERROR events: ${events.map(_.getMessage)}")
      assertTrue(events.forall(e => !e.getMessage.contains("KafkaStorageException") &&
        !e.getThrowableClassName.orElse("").contains("KafkaStorageException")),
        s"Unexpected KafkaStorageException in events: ${events.map(e => (e.getMessage, e.getThrowableClassName))}")
      val warnEvents = events.filter(_.getLevel == "WARN")
      assertEquals(2, warnEvents.size, s"Expected 2 WARN events, got: ${warnEvents.map(_.getMessage)}")
      assertTrue(warnEvents.forall(_.getMessage.contains("KAFKA_STORAGE_ERROR")))
      Seq(tp1, tp2).foreach { tp =>
        assertFalse(failedPartitions.contains(tp), s"Expected $tp to stay retriable, not marked failed")
      }
      assertEquals(2, thread.partitionCount)
    }
  }

  @Test
  def testKafkaStorageErrorSuppressedDuringShutdownAndOtherErrorsStillLogError(): Unit = {
    val props = TestUtils.createBrokerConfig(nodeId = 1)
    val config = KafkaConfig.fromProps(props)
    val leader = mock(classOf[LeaderEndPoint])
    when(leader.brokerEndPoint()).thenReturn(new BrokerEndPoint(0, "localhost", 9092))
    when(leader.isTruncationOnFetchSupported).thenReturn(true)
    val partition = mock(classOf[Partition])
    val log = mock(classOf[UnifiedLog])
    when(log.latestEpoch).thenReturn(Optional.of(Int.box(0)))
    when(partition.localLogOrException).thenReturn(log)
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.getPartitionOrException(any[TopicPartition]())).thenReturn(partition)
    when(replicaManager.localLogOrException(any())).thenReturn(log)

    val thread = new ConsolidationFetcherThread("consolidation-fetcher-test", leader, config, failedPartitions,
      replicaManager, QuotaFactory.UNBOUNDED_QUOTA, "[ConsolidationFetcherTest] ")

    val tp1 = new TopicPartition("test-topic", 0)
    val tp2 = new TopicPartition("test-topic", 1)
    thread.addPartitions(Map(
      tp1 -> InitialFetchState(Some(Uuid.randomUuid()), new BrokerEndPoint(0, "localhost", 9092), 0, 0L),
      tp2 -> InitialFetchState(Some(Uuid.randomUuid()), new BrokerEndPoint(0, "localhost", 9092), 0, 0L)
    ))

    // Initiate shutdown so `isRunning` is false. `KAFKA_STORAGE_ERROR` logs only at `DEBUG`.
    thread.initiateShutdown()
    val fetchMap = new util.LinkedHashMap[TopicPartition, FetchRequest.PartitionData]()
    fetchMap.put(tp1, new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 1024, Optional.of(0)))
    fetchMap.put(tp2, new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 1024, Optional.of(0)))
    val respMap = new util.HashMap[TopicPartition, FetchResponseData.PartitionData]()
    respMap.put(tp1, new FetchResponseData.PartitionData()
      .setPartitionIndex(tp1.partition())
      .setErrorCode(Errors.KAFKA_STORAGE_ERROR.code()))
    respMap.put(tp2, new FetchResponseData.PartitionData()
      .setPartitionIndex(tp2.partition())
      .setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code()))
    val fetchBuilder = FetchRequest.Builder.forReplica(12, 1, 0L, 0, 0, fetchMap)
    when(leader.buildFetch(any())).thenReturn(
      new ResultWithPartitions(Optional.of(new ReplicaFetch(fetchMap, fetchBuilder)), util.Set.of[TopicPartition]())
    )
    when(leader.fetch(any())).thenReturn(respMap)

    Using.resource(LogCaptureAppender.createAndRegister(classOf[ConsolidationFetcherThread])) { appender =>
      thread.doWork()

      val events = appender.getEvents.asScala
      assertTrue(events.filter(_.getLevel == "WARN").isEmpty,
        s"Expected no WARN during shutdown, got: ${events.filter(_.getLevel == "WARN").map(_.getMessage)}")
      val errorEvents = events.filter(_.getLevel == "ERROR")
      assertEquals(1, errorEvents.size, s"Expected 1 ERROR for UNKNOWN_SERVER_ERROR, got: ${errorEvents.map(_.getMessage)}")
      assertTrue(errorEvents.head.getMessage.contains(tp2.toString))
    }
  }

  @Test
  def testLocalDiskKafkaStorageExceptionInProcessPartitionDataStillLogsErrorAndFailsPartition(): Unit = {
    val props = TestUtils.createBrokerConfig(nodeId = 1)
    val config = KafkaConfig.fromProps(props)
    val leader = mock(classOf[LeaderEndPoint])
    when(leader.brokerEndPoint()).thenReturn(new BrokerEndPoint(0, "localhost", 9092))
    when(leader.isTruncationOnFetchSupported).thenReturn(true)
    val partition = mock(classOf[Partition])
    val log = mock(classOf[UnifiedLog])
    when(log.latestEpoch).thenReturn(Optional.of(Int.box(0)))
    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any(), any(), any())).thenThrow(new KafkaStorageException("local disk I/O failure"))
    val replicaManager = mockReplicaManager(partition)
    when(replicaManager.getPartitionOrException(any[TopicPartition]())).thenReturn(partition)
    when(replicaManager.localLogOrException(any())).thenReturn(log)
    when(replicaManager.classicToDisklessStartOffset(any())).thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    when(replicaManager.disklessLeaderEpoch(any())).thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)

    val thread = new ConsolidationFetcherThread("consolidation-fetcher-test", leader, config, failedPartitions,
      replicaManager, QuotaFactory.UNBOUNDED_QUOTA, "[ConsolidationFetcherTest] ")

    thread.addPartitions(Map(topicPartition -> InitialFetchState(Some(Uuid.randomUuid()), new BrokerEndPoint(0, "localhost", 9092), 0, 0L)))
    val fetchMap = new util.LinkedHashMap[TopicPartition, FetchRequest.PartitionData]()
    fetchMap.put(topicPartition, new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 1024, Optional.of(0)))
    val records = MemoryRecords.withRecords(0L, Compression.NONE, new SimpleRecord("v".getBytes(StandardCharsets.UTF_8)))
    val respMap = new util.HashMap[TopicPartition, FetchResponseData.PartitionData]()
    respMap.put(topicPartition, new FetchResponseData.PartitionData()
      .setPartitionIndex(topicPartition.partition())
      .setErrorCode(Errors.NONE.code())
      .setHighWatermark(1L)
      .setRecords(records))
    val fetchBuilder = FetchRequest.Builder.forReplica(12, 1, 0L, 0, 0, fetchMap)
    when(leader.buildFetch(any())).thenReturn(
      new ResultWithPartitions(Optional.of(new ReplicaFetch(fetchMap, fetchBuilder)), util.Set.of[TopicPartition]())
    )
    when(leader.fetch(any())).thenReturn(respMap)

    Using.resource(LogCaptureAppender.createAndRegister(classOf[ConsolidationFetcherThread])) { appender =>
      thread.doWork()

      assertTrue(failedPartitions.contains(topicPartition), "Expected local-disk KafkaStorageException to mark partition failed")
      val storageErrors = appender.getEvents.asScala.filter(e =>
        e.getLevel == "ERROR" && e.getThrowableClassName.orElse("").contains("KafkaStorageException")
      )
      assertEquals(1, storageErrors.size, s"Expected 1 ERROR with KafkaStorageException, got: ${appender.getEvents.asScala.map(_.getMessage)}")
    }
  }

  @Test
  def testBrokerLevelLaggingCountGauges(): Unit = {
    assertEquals(0L, findBrokerGaugeValue("ConsolidationRegisteredPartitions"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLaggingPartitions"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLaggingTopics"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationTotalLaggingPartitions"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationTotalLaggingTopics"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLagMax"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationTotalLagMax"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    val tpA0 = new TopicPartition("topic-a", 0)
    val tpA1 = new TopicPartition("topic-a", 1)
    val tpB0 = new TopicPartition("topic-b", 0)
    Seq(tpA0, tpA1, tpB0).foreach(metrics.registerPartition)

    assertEquals(3L, findBrokerGaugeValue("ConsolidationRegisteredPartitions"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLaggingPartitions"))
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLaggingTopics"))

    // tpA0, tpA1, and tpB0 lag locally. Only topic-a partitions lag on remote total.
    metrics.updateLocalLag(tpA0, 50L)
    metrics.updateLocalLag(tpA1, 10L)
    metrics.updateLocalLag(tpB0, 5L)
    metrics.updateTotalLag(tpA0, 100L)
    metrics.updateTotalLag(tpA1, 20L)

    assertEquals(3L, findBrokerGaugeValue("ConsolidationLocalLaggingPartitions"))
    assertEquals(2L, findBrokerGaugeValue("ConsolidationLocalLaggingTopics"))
    assertEquals(2L, findBrokerGaugeValue("ConsolidationTotalLaggingPartitions"))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationTotalLaggingTopics"))
    assertEquals(50L, findBrokerGaugeValue("ConsolidationLocalLagMax"))
    assertEquals(100L, findBrokerGaugeValue("ConsolidationTotalLagMax"))

    // Catching up tpA0 leaves tpA1 lagging, so topic-a still counts as one lagging topic.
    metrics.updateLocalLag(tpA0, 0L)
    metrics.updateTotalLag(tpA0, 0L)
    assertEquals(2L, findBrokerGaugeValue("ConsolidationLocalLaggingPartitions"))
    assertEquals(2L, findBrokerGaugeValue("ConsolidationLocalLaggingTopics"))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationTotalLaggingPartitions"))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationTotalLaggingTopics"))
    assertEquals(10L, findBrokerGaugeValue("ConsolidationLocalLagMax"))
    assertEquals(20L, findBrokerGaugeValue("ConsolidationTotalLagMax"))

    // Unregistering tpB0 drops registered and local lagging counts.
    metrics.unregisterPartition(tpB0)
    assertEquals(2L, findBrokerGaugeValue("ConsolidationRegisteredPartitions"))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationLocalLaggingPartitions"))
    assertEquals(1L, findBrokerGaugeValue("ConsolidationLocalLaggingTopics"))

    metrics.close()
    assertNull(findBrokerGaugeOrNull("ConsolidationRegisteredPartitions"))
    assertNull(findBrokerGaugeOrNull("ConsolidationLocalLaggingPartitions"))
    assertNull(findBrokerGaugeOrNull("ConsolidationLocalLaggingTopics"))
    assertNull(findBrokerGaugeOrNull("ConsolidationTotalLaggingPartitions"))
    assertNull(findBrokerGaugeOrNull("ConsolidationTotalLaggingTopics"))
    assertNull(findBrokerGaugeOrNull("ConsolidationLocalLagMax"))
    assertNull(findBrokerGaugeOrNull("ConsolidationTotalLagMax"))
    assertNull(findBrokerGaugeOrNull("ConsolidationLocalLagMaxAgeMs"))
  }

  @Test
  def testBrokerLevelLocalLagMaxAgeMs(): Unit = {
    metrics.close()
    val mockTime = new org.apache.kafka.common.utils.MockTime(0L, 1_000_000L, 0L)
    metrics = new ConsolidationMetrics(mockTime)

    val tpA0 = new TopicPartition("topic-a", 0)
    val tpB0 = new TopicPartition("topic-b", 0)
    metrics.registerPartition(tpA0)
    metrics.registerPartition(tpB0)
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    // tpA0 lags with a record from 5 seconds ago, tpB0 lags with a record from 1 second ago.
    metrics.updateLocalLag(tpA0, 100L, 995_000L)
    metrics.updateLocalLag(tpB0, 50L, 999_000L)
    assertEquals(5_000L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    // Advancing the clock without new appends lets the stalled partition's age grow.
    mockTime.sleep(3_000L)
    assertEquals(8_000L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    // Catching up tpA0 drops max age down to tpB0 (4 seconds).
    metrics.updateLocalLag(tpA0, 0L, 1_003_000L)
    assertEquals(4_000L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    // Catching up tpB0 resets max age to 0.
    metrics.updateLocalLag(tpB0, 0L, 1_003_000L)
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))

    // After an idle gap, an empty lagging fetch seeds the clock at now instead of inheriting
    // the pre-idle record timestamp, and grows with real stall time.
    mockTime.sleep(60_000L)
    metrics.updateLocalLag(tpA0, 10L)
    assertEquals(0L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))
    mockTime.sleep(2_500L)
    assertEquals(2_500L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))
    metrics.updateLocalLag(tpA0, 0L)

    // Kafka accepts record timestamp 0 (`NO_TIMESTAMP` is -1).
    metrics.updateLocalLag(tpB0, 5L, 0L)
    assertEquals(mockTime.milliseconds(), findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))
    metrics.updateLocalLag(tpB0, 0L)

    // Verify ConsolidationFetcherThread.processPartitionData forwards LogAppendInfo.maxTimestamp().
    val partition = mockPartitionWithLog(logEndOffset = 80L, highestOffsetInRemoteStorage = 60L, appendedValidBytes = 128)
    val appendInfo = mock(classOf[LogAppendInfo])
    when(appendInfo.validBytes).thenReturn(128)
    when(appendInfo.maxTimestamp()).thenReturn(mockTime.milliseconds() - 10_000L)
    when(partition.appendRecordsToFollowerOrFutureReplica(any[MemoryRecords], any[Boolean], any[Int]))
      .thenReturn(Some(appendInfo))
    val replicaManager = mockReplicaManager(partition)
    val thread = createConsolidationFetcherThread(replicaManager, Some(metrics))
    metrics.registerPartition(topicPartition)

    thread.processPartitionData(topicPartition, 80L, Int.MaxValue, buildPartitionData(100L))
    assertEquals(10_000L, findBrokerGaugeValue("ConsolidationLocalLagMaxAgeMs"))
  }

  private def findBrokerGaugeOrNull(name: String): com.yammer.metrics.core.Gauge[_] = {
    KafkaYammerMetrics.defaultRegistry.allMetrics.asScala
      .find { case (metricName, _) =>
        metricName.getName == name && metricName.getScope == null
      }
      .map(_._2.asInstanceOf[com.yammer.metrics.core.Gauge[_]])
      .orNull
  }

  private def findGaugeOrNull(name: String, tp: TopicPartition): com.yammer.metrics.core.Gauge[_] = {
    val expectedScope = s"partition.${tp.partition}.topic.${tp.topic.replace(".", "_")}"
    KafkaYammerMetrics.defaultRegistry.allMetrics.asScala
      .find { case (metricName, _) =>
        metricName.getName == name && metricName.getScope == expectedScope
      }
      .map(_._2.asInstanceOf[com.yammer.metrics.core.Gauge[_]])
      .orNull
  }

  private def findGaugeValue(name: String, tp: TopicPartition): Long = {
    val gauge = findGaugeOrNull(name, tp)
    assertNotNull(gauge, s"Gauge $name not found for $tp")
    gauge.asInstanceOf[com.yammer.metrics.core.Gauge[Long]].value()
  }

  private def findBrokerGaugeValue(name: String): Long = {
    val gauge = KafkaYammerMetrics.defaultRegistry.allMetrics.asScala
      .find { case (metricName, _) =>
        metricName.getName == name && metricName.getScope == null
      }
      .map(_._2.asInstanceOf[com.yammer.metrics.core.Gauge[Long]])
      .orNull
    assertNotNull(gauge, s"Broker-level gauge $name not found")
    gauge.value()
  }
}
