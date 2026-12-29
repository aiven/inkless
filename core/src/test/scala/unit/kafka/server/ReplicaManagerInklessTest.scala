/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.server

import io.aiven.inkless.cache.{CaffeineCrossTierLogStartCache, CrossTierLogStartCache}
import io.aiven.inkless.common.SharedState
import io.aiven.inkless.config.InklessConfig
import io.aiven.inkless.consolidation.{ConsolidatedDisklessLogPruner, ConsolidationFetcherManager, CrossTierDeleteRecords, DisklessLeaderEndPoint}
import io.aiven.inkless.consume.{ConcatenatedRecords, FetchHandler, FetchOffsetHandler, InklessFetchOffsetMetrics}
import io.aiven.inkless.control_plane.{AdvanceCrossTierLogStartOffsetRequest, AdvanceCrossTierLogStartOffsetResponse, BatchInfo, BatchMetadata, ControlPlane, ControlPlaneException, ControlPlaneUnavailableException, FindBatchResponse, MetadataView, PruneDisklessLogsRequest, DeleteRecordsResponse => CpDeleteRecordsResponse, ListOffsetsRequest => CpListOffsetsRequest, ListOffsetsResponse => CpListOffsetsResponse}
import io.aiven.inkless.delete.ConsolidatedDisklessLogPrunerMetrics
import io.aiven.inkless.produce.AppendHandler
import kafka.cluster.Partition
import org.apache.kafka.server.quota.QuotaFactory
import org.apache.kafka.server.quota.QuotaFactory.QuotaManagers
import kafka.server.metadata.InklessMetadataView
import kafka.server.share.DelayedShareFetch
import kafka.utils.TestUtils
import kafka.utils.TestUtils.waitUntilTrue
import org.apache.kafka.storage.internals.log.LogManager
import org.apache.kafka.common.config.TopicConfig
import org.apache.kafka.coordinator.transaction.TransactionLogConfig
import org.apache.kafka.common.{DirectoryId, IsolationLevel, Node, TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.network.ListenerName
import org.apache.kafka.common.compress.Compression
import org.apache.kafka.common.errors.{KafkaStorageException, NotLeaderOrFollowerException, OffsetOutOfRangeException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.message.ListOffsetsRequestData.{ListOffsetsPartition, ListOffsetsTopic}
import org.apache.kafka.common.message.ListOffsetsResponseData.{ListOffsetsPartitionResponse, ListOffsetsTopicResponse}
import org.apache.kafka.common.message.{DeleteRecordsResponseData, FetchResponseData}
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.{OffsetForLeaderPartition, OffsetForLeaderTopic}
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.EpochEndOffset
import org.apache.kafka.common.metadata.{PartitionChangeRecord, PartitionRecord, RemoveTopicRecord, TopicRecord}
import org.apache.kafka.common.metrics.Metrics
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.record.internal._
import org.apache.kafka.common.replica.ClientMetadata.DefaultClientMetadata
import org.apache.kafka.common.security.auth.KafkaPrincipal
import org.apache.kafka.common.requests._
import org.apache.kafka.common.requests.FetchRequest.PartitionData
import org.apache.kafka.common.requests.ProduceResponse.PartitionResponse
import org.apache.kafka.common.utils.{Time, Utils}
import org.apache.kafka.image._
import org.apache.kafka.metadata.{InitDisklessLogFields, KRaftMetadataCache, LeaderAndIsr, LeaderRecoveryState, PartitionRegistration}
import org.apache.kafka.server.HostedPartition
import org.apache.kafka.server.LeaderEndPoint
import org.apache.kafka.server.common.{KRaftVersion, MetadataVersion, OffsetAndEpoch, StopPartition}
import org.apache.kafka.server.config.ServerConfigs
import org.apache.kafka.server.log.remote.storage.{LeaderEpochNotAvailableException, RemoteLogManager, RemoteLogManagerConfig, RemoteLogSegmentId, RemoteLogSegmentMetadata, RemoteLogSegmentState, RemoteStorageManager}
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.PartitionFetchState
import org.apache.kafka.server.purgatory.{DelayedDeleteRecords, DelayedOperationPurgatory, DelayedProduce, DelayedRemoteFetch, DelayedRemoteListOffsets, TopicPartitionOperationKey}
import org.apache.kafka.server.storage.log.{FetchIsolation, FetchParams, FetchPartitionData}
import org.apache.kafka.server.util.{MockScheduler, MockTime}
import org.apache.kafka.server.util.timer.MockTimer
import org.apache.kafka.server.metrics.KafkaYammerMetrics
import org.apache.kafka.storage.log.metrics.BrokerTopicStats
import org.apache.kafka.storage.internals.checkpoint.LazyOffsetCheckpoints
import org.apache.kafka.storage.internals.epoch.LeaderEpochFileCache
import org.apache.kafka.storage.internals.log.{AppendOrigin, AsyncOffsetReadFutureHolder, EpochEntry, FetchDataInfo, LogConfig, LogDirFailureChannel, LogOffsetMetadata, LogOffsetSnapshot, LogReadInfo, LogOffsetsListener, LogReadResult, LogStartOffsetIncrementReason, OffsetResultHolder, ProducerStateManager, ProducerStateManagerConfig, RemoteLogReadResult, RemoteStorageFetchInfo, UnifiedLog}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}
import org.mockito.stubbing.OngoingStubbing
import org.mockito.ArgumentMatchers._
import org.mockito.Mockito._
import org.mockito.{Answers, ArgumentCaptor, ArgumentMatchers, MockedConstruction, Mockito}

import java.io.{ByteArrayInputStream, File, IOException}
import java.net.InetAddress
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util
import java.util.{Collections, Optional, OptionalInt, OptionalLong, Properties}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, CountDownLatch, ExecutorService, Executors, FutureTask, TimeUnit}
import java.util.function.Consumer
import scala.collection.{Map, Seq, mutable}
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters.RichOptional
import org.apache.kafka.server.quota.ReplicationQuotaManager
import org.apache.kafka.server.partition.AlterPartitionManager

class ReplicaManagerInklessTest {

  private def createLogConfig(remoteLogStorageEnable: Boolean): LogConfig = {
    val logProps = new Properties()
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, remoteLogStorageEnable: java.lang.Boolean)
    new LogConfig(logProps)
  }

  private val metrics = new Metrics
  private val time = new MockTime
  private var quotaManager: QuotaManagers = _
  private var alterPartitionManager: AlterPartitionManager = _

  @BeforeEach
  def setUp(): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)
    alterPartitionManager = mock(classOf[AlterPartitionManager])
    quotaManager = QuotaFactory.instantiate(config, metrics, time, "", "")
  }

  @AfterEach
  def tearDown(): Unit = {
    Option(quotaManager).foreach(_.shutdown())
    metrics.close()
  }

  val RECORDS: MemoryRecords = MemoryRecords.withRecords(
    2.toByte, 0L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "hello".getBytes())
  )

  // A single-record local batch whose nextOffset == 100, i.e. it ends exactly at the seal
  // (classicToDisklessStartOffset = 100) used by the consolidating-fetch tests. The supplement is
  // only emitted once the local read reaches the seal, so end-to-end tests that exercise the
  // supplement merge must model a local read that ends there (not below it). Same byte size as
  // RECORDS, so RECORDS.sizeInBytes can still be used for minBytes thresholds.
  val RECORDS_AT_SEAL: MemoryRecords = MemoryRecords.withRecords(
    2.toByte, 99L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "hello".getBytes())
  )

  // Real local-log reads return FileRecords, not MemoryRecords. Use this to match production types.
  private def memoryRecordsToFileRecords(records: MemoryRecords): FileRecords = {
    val file = TestUtils.tempFile()
    val fileRecords = FileRecords.open(file)
    try {
      fileRecords.append(records)
      fileRecords.flush()
    } catch {
      case e: Throwable =>
        fileRecords.close()
        throw e
    }
    fileRecords
  }
  val disklessTopicPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "diskless")
  val classicTopicPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "classic")

  @Test
  def testAppendDisklessEntries(): Unit = {
    val entriesPerPartition = Map(disklessTopicPartition -> RECORDS)
    val disklessResponse = Map(disklessTopicPartition -> new PartitionResponse(Errors.NONE))
    val disklessFutureResult = CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
      disklessResponse.asJava
    )
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(disklessFutureResult)
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesPerPartition,
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1)).apply(disklessResponse.asJava)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDisklessLeaderEpochDelegatesToMetadataView(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(disklessTopicPartition.topicPartition()))
        .thenReturn(7)

      assertEquals(7, replicaManager.disklessLeaderEpoch(disklessTopicPartition.topicPartition()))
      verify(replicaManager.inklessMetadataView()).getDisklessLeaderEpoch(disklessTopicPartition.topicPartition())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testConsolidationLeaderEpochFollowsSwitchPhase(): Unit = {
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = createReplicaManager(
      List(tp.topic),
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(tp.topic))
    try {
      val metadataView = replicaManager.inklessMetadataView()
      assertEquals(Some(LeaderAndIsr.INITIAL_LEADER_EPOCH), replicaManager.consolidationLeaderEpoch(tp))

      when(metadataView.getDisklessLeaderEpoch(tp)).thenReturn(4)
      when(metadataView.isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(true)
      assertEquals(None, replicaManager.consolidationLeaderEpoch(tp))

      when(metadataView.isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(false)
      assertEquals(Some(4), replicaManager.consolidationLeaderEpoch(tp))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testConsolidationLeaderEpochIsEmptyWithoutConsolidation(): Unit = {
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = createReplicaManager(List(tp.topic))
    try {
      assertEquals(None, replicaManager.consolidationLeaderEpoch(tp))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testClassicToDisklessStartOffsetDelegatesToMetadataView(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(42L)

      assertEquals(42L, replicaManager.classicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendValidDisklessAndInvalidClassic(): Unit = {
    val entriesPerPartition = Map(
      disklessTopicPartition -> RECORDS,
      classicTopicPartition -> RECORDS,
    )
    val disklessResponse = Map(disklessTopicPartition -> new PartitionResponse(Errors.NONE))
    val disklessFutureResult = CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
      disklessResponse.asJava
    )
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(disklessFutureResult)
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesPerPartition,
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))
        .apply(
          (disklessResponse ++
            // ReplicaManager will always reply with UNKNOWN_TOPIC_OR_PARTITION because topic does not exist.
            Map(classicTopicPartition -> new PartitionResponse(Errors.UNKNOWN_TOPIC_OR_PARTITION))).asJava
        )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendDisklessAndClassicEntries(): Unit = {
    val entriesPerPartition = Map(
      disklessTopicPartition -> RECORDS,
      classicTopicPartition -> RECORDS,
    )
    val disklessResponse = Map(disklessTopicPartition -> new PartitionResponse(Errors.NONE))
    val disklessFutureResult = CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
      disklessResponse.asJava
    )
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(disklessFutureResult)
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      val topicDelta = new TopicsDelta(TopicsImage.EMPTY)
      topicDelta.replay(new TopicRecord()
        .setName(classicTopicPartition.topic)
        .setTopicId(classicTopicPartition.topicId)
      )
      topicDelta.replay(new PartitionRecord()
        .setTopicId(classicTopicPartition.topicId)
        .setPartitionId(classicTopicPartition.partition)
        .setLeader(1)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
        .setReplicas(List[Integer](1).asJava)
        .setIsr(List[Integer](1).asJava)
      )

      val metadataImage = imageFromTopics(topicDelta.apply())
      replicaManager.applyDelta(topicDelta, metadataImage)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesPerPartition,
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))
        .apply(
          (disklessResponse ++
            Map(classicTopicPartition -> new PartitionResponse(Errors.NONE, 0, -1, 0))).asJava
        )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendWithInvalidDisklessAndValidCLassic(): Unit = {
    val entriesPerPartition = Map(
      disklessTopicPartition -> RECORDS,
      classicTopicPartition -> RECORDS,
    )
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          util.Map.of(disklessTopicPartition, new PartitionResponse(Errors.INVALID_REQUEST))
      ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      val topicDelta = new TopicsDelta(TopicsImage.EMPTY)
      topicDelta.replay(new TopicRecord()
        .setName(classicTopicPartition.topic)
        .setTopicId(classicTopicPartition.topicId)
      )
      topicDelta.replay(new PartitionRecord()
        .setTopicId(classicTopicPartition.topicId)
        .setPartitionId(classicTopicPartition.partition)
        .setLeader(1)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
        .setReplicas(List[Integer](1).asJava)
        .setIsr(List[Integer](1).asJava)
      )

      val metadataImage = imageFromTopics(topicDelta.apply())
      replicaManager.applyDelta(topicDelta, metadataImage)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesPerPartition,
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))
        .apply(Map(
          // diskless entries get an INVALID_REQUEST
          disklessTopicPartition -> new PartitionResponse(Errors.INVALID_REQUEST),
          // classic entries get a regular response, in this case the topic does not exist
          classicTopicPartition -> new PartitionResponse(Errors.NONE, 0, -1, 0)
        ).asJava)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendWithInvalidDisklessAndClassic(): Unit = {
    val entriesPerPartition = Map(
      disklessTopicPartition -> RECORDS,
      classicTopicPartition -> RECORDS,
    )
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.failedFuture[util.Map[TopicIdPartition, PartitionResponse]](
           new Exception()
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesPerPartition,
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))
        .apply(Map(
          // diskless entries get an UNKNOWN_SERVER_ERROR for the write failure
          disklessTopicPartition -> new PartitionResponse(Errors.UNKNOWN_SERVER_ERROR),
          // classic entries get a regular response, in this case the topic does not exist
          classicTopicPartition -> new PartitionResponse(Errors.UNKNOWN_TOPIC_OR_PARTITION),
        ).asJava)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendDisklessSwitchPendingReturnsReplicaNotAvailable(): Unit = {
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          util.Map.of[TopicIdPartition, PartitionResponse]()
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = Map(disklessTopicPartition -> RECORDS),
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))(
        Map(disklessTopicPartition -> new PartitionResponse(Errors.REPLICA_NOT_AVAILABLE)).asJava
      )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendDisklessSwitchPendingWithReadyPartitions(): Unit = {
    val switchedPartition = new TopicIdPartition(Uuid.randomUuid(), 1, "diskless")
    val switchedPartitionResponse = Map(switchedPartition -> new PartitionResponse(Errors.NONE))
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          switchedPartitionResponse.asJava
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(switchedPartition.topicPartition()))
        .thenReturn(100L)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = Map(disklessTopicPartition -> RECORDS, switchedPartition -> RECORDS),
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))(
        Map(
          disklessTopicPartition -> new PartitionResponse(Errors.REPLICA_NOT_AVAILABLE),
          switchedPartition -> new PartitionResponse(Errors.NONE),
        ).asJava
      )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendDisklessSwitchPendingWithHandlerFailure(): Unit = {
    val switchedPartition = new TopicIdPartition(Uuid.randomUuid(), 1, "diskless")
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.failedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          new Exception("control plane unavailable")
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(switchedPartition.topicPartition()))
        .thenReturn(100L)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = Map(disklessTopicPartition -> RECORDS, switchedPartition -> RECORDS),
        responseCallback = responseCallback,
      )

      // Pending partition is unaffected by the handler failure — only ready entries get the error fallback
      verify(responseCallback, times(1))(
        Map(
          disklessTopicPartition -> new PartitionResponse(Errors.REPLICA_NOT_AVAILABLE),
          switchedPartition -> new PartitionResponse(Errors.UNKNOWN_SERVER_ERROR),
        ).asJava
      )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendDisklessSwitchPendingWithClassicEntries(): Unit = {
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          util.Map.of[TopicIdPartition, PartitionResponse]()
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      appendHandlerCtor.close()
    }

    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = Map(disklessTopicPartition -> RECORDS, classicTopicPartition -> RECORDS),
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))(
        Map(
          disklessTopicPartition -> new PartitionResponse(Errors.REPLICA_NOT_AVAILABLE),
          classicTopicPartition -> new PartitionResponse(Errors.UNKNOWN_TOPIC_OR_PARTITION),
        ).asJava
      )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testAppendAlwaysDisklessPartitionIsUnaffected(): Unit = {
    val expectedResponse = Map(disklessTopicPartition -> new PartitionResponse(Errors.NONE))
    val appendHandlerCtorMockInitializer: MockedConstruction.MockInitializer[AppendHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture[util.Map[TopicIdPartition, PartitionResponse]](
          expectedResponse.asJava
        ))
    }
    val appendHandlerCtor = mockConstruction(classOf[AppendHandler], appendHandlerCtorMockInitializer)
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val responseCallback = mock(classOf[Function[util.Map[TopicIdPartition, PartitionResponse], Unit]])
      replicaManager.appendRecords(
        timeout = 0,
        requiredAcks = -1,
        internalTopicsAllowed = true,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = Map(disklessTopicPartition -> RECORDS),
        responseCallback = responseCallback,
      )

      verify(responseCallback, times(1))(expectedResponse.asJava)
      verify(appendHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      appendHandlerCtor.close()
    }
  }

  @Test
  def testDeleteRecordsHybridBelowStartOffsetDeletesOnlyLocalLog(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 50L),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(50L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(50L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsIsRejectedWhileTheSwitchIsPending(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val tp = disklessTopicPartition.topicPartition()
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(true)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(tp -> 50L),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.INVALID_REQUEST.code, responseData(tp).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(tp).lowWatermark)
      assertEquals(0L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Below the seal, at the seal, past the seal, and HIGH_WATERMARK.
  @ParameterizedTest
  @ValueSource(longs = Array(50L, 101L, 150L, -1L))
  def testDeleteRecordsIsRejectedInPhaseOne(offset: Long): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val tp = disklessTopicPartition.topicPartition()
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(101L)
      when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(true)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(tp -> offset),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.INVALID_REQUEST.code, responseData(tp).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(tp).lowWatermark)
      assertEquals(0L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The record that starts the switch can arrive between the check at the start of deleteRecords and the
  // classification of the partitions. The two reads then disagree.
  @ParameterizedTest
  @ValueSource(longs = Array(50L, DeleteRecordsRequest.HIGH_WATERMARK))
  def testDeleteRecordsIsRejectedWhenTheSwitchStartsAfterTheFirstCheck(offset: Long): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val tp = disklessTopicPartition.topicPartition()
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(false)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(tp -> offset),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.INVALID_REQUEST.code, responseData(tp).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(tp).lowWatermark)
      assertEquals(0L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, never()).deleteRecords(anyList())
      verify(controlPlane, never()).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // A partition that the request classified as classic keeps the wait for the followers, even if its topic
  // looks like a consolidating diskless topic by the time the local delete finishes.
  @Test
  def testDeleteRecordsOfAClassicPartitionWaitsForFollowersWhenTheSwitchStartsMeanwhile(): Unit = {
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      // Broker 2 is alive in this image, so the leader waits for its log start offset.
      replicaManager.metadataCache.asInstanceOf[KRaftMetadataCache].setImage(imageFromTopics(TopicsImage.EMPTY))
      val tp = classicTopicPartition.topicPartition()
      val partition = setupHybridLeaderPartition(replicaManager, classicTopicPartition, localEndOffset = 50L)
      val localId = replicaManager.config.brokerId
      partition.makeLeader(
        partitionRegistration(
          localId,
          leaderEpoch = 1,
          isr = Array(localId, 2),
          partitionEpoch = 1,
          replicas = Array(localId, 2)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        None)
      when(replicaManager.inklessMetadataView().isConsolidatingDisklessTopic(tp.topic)).thenReturn(true)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(tp -> 20L),
        responseCallback = response => responseData = response,
      )

      // The follower never reports its log start offset, so the request times out. It doesn't succeed at once.
      waitUntilTrue(() => responseData.nonEmpty, "The delete records response was not completed")
      assertEquals(Errors.REQUEST_TIMED_OUT.code, responseData(tp).errorCode)
      assertEquals(20L, partition.localLogOrException.logStartOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsRejectsOnlyThePartitionsBeingSwitched(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val tp = disklessTopicPartition.topicPartition()
      val classicTp = classicTopicPartition.topicPartition()
      val classicPartition = setupHybridLeaderPartition(replicaManager, classicTopicPartition, localEndOffset = 50L)
      val switchingPartition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(101L)
      when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)).thenReturn(true)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(classicTp -> 20L, tp -> 50L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.size == 2, "The delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(classicTp).errorCode)
      assertEquals(20L, responseData(classicTp).lowWatermark)
      assertEquals(20L, classicPartition.localLogOrException.logStartOffset)
      assertEquals(Errors.INVALID_REQUEST.code, responseData(tp).errorCode)
      assertEquals(0L, switchingPartition.localLogOrException.logStartOffset)
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsHybridPastStartOffsetDeletesLocalThenDiskless(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Hybrid delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(101L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsMixedClassicAndPureDisklessSplitsRequest(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(80L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
    )
    try {
      val classicPartition = setupHybridLeaderPartition(replicaManager, classicTopicPartition, localEndOffset = 50L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(
          classicTopicPartition.topicPartition() -> 20L,
          disklessTopicPartition.topicPartition() -> 80L,
        ),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.size == 2, "Mixed delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(classicTopicPartition.topicPartition()).errorCode)
      assertEquals(20L, responseData(classicTopicPartition.topicPartition()).lowWatermark)
      assertEquals(20L, classicPartition.localLogOrException.logStartOffset)
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(80L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsMixedClassicAndDisklessWithoutInterceptorOnlyFailsDiskless(): Unit = {
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      inklessSharedStateEnabled = false,
    )
    try {
      val classicPartition = setupHybridLeaderPartition(replicaManager, classicTopicPartition, localEndOffset = 50L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(
          classicTopicPartition.topicPartition() -> 20L,
          disklessTopicPartition.topicPartition() -> 80L,
        ),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.NONE.code, responseData(classicTopicPartition.topicPartition()).errorCode)
      assertEquals(20L, responseData(classicTopicPartition.topicPartition()).lowWatermark)
      assertEquals(20L, classicPartition.localLogOrException.logStartOffset)
      assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsConsolidatingDisklessWithLocalLogDeletesLocalThenDiskless(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    when(controlPlane.advanceCrossTierLogStartOffset(anyList()))
      .thenReturn(util.List.of(AdvanceCrossTierLogStartOffsetResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Consolidating delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(101L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsConsolidatingClassicPrefixReportsCrossTierLowWatermarkWithoutDisklessLeg(): Unit = {
    // A delete entirely within the classic/remote prefix of a switched consolidating topic
    // (before classicToDisklessStartOffset) routes only to the local leg -- no diskless (WAL) leg --
    // and its low watermark must come from the control-plane cross-tier earliest, not the ISR.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.advanceCrossTierLogStartOffset(anyList()))
      .thenReturn(util.List.of(AdvanceCrossTierLogStartOffsetResponse.success(50L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 200L)
      // switched topic: the classic prefix ends at 100, and we delete before 50 (inside that prefix).
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 50L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Cross-tier delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      // Low watermark comes from the control-plane cross-tier earliest (advance), not the ISR.
      assertEquals(50L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      // Local leg still ran and trimmed the leader's local log: local log start advanced to 50.
      assertEquals(50L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).advanceCrossTierLogStartOffset(anyList())
      // No WAL data below the classic prefix, so the diskless leg must not run.
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsSwitchedConsolidatingPastSealAdvancesLeaderLocalLogStart(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    when(controlPlane.advanceCrossTierLogStartOffset(anyList()))
      .thenReturn(util.List.of(AdvanceCrossTierLogStartOffsetResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 200L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Switched consolidating delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      val log = partition.localLogOrException
      assertEquals(150L, log.logStartOffset)
      assertThrows(classOf[OffsetOutOfRangeException],
        () => log.read(100L, Int.MaxValue, FetchIsolation.HIGH_WATERMARK, true))
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
      verify(controlPlane, timeout(5000)).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsSwitchedConsolidatingPastLocalHighWatermarkCutsAtHighWatermark(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    when(controlPlane.advanceCrossTierLogStartOffset(anyList()))
      .thenReturn(util.List.of(AdvanceCrossTierLogStartOffsetResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 120L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Lagging switched consolidating delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(120L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsConsolidatingOverridesLowWatermarkWithCrossTierEarliest(): Unit = {
    // For a hybrid consolidating delete (into the WAL) both legs run, but the reported low watermark
    // is the control-plane cross-tier earliest (advance), which may differ from the WAL log start.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    when(controlPlane.advanceCrossTierLogStartOffset(anyList()))
      .thenReturn(util.List.of(AdvanceCrossTierLogStartOffsetResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Hybrid consolidating delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(101L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
      verify(controlPlane, timeout(5000)).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  private def deleteRecordsWithAdvanceStub(stub: OngoingStubbing[util.List[AdvanceCrossTierLogStartOffsetResponse]] => Unit)
  : DeleteRecordsResponseData.DeleteRecordsPartitionResult = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    stub(when(controlPlane.advanceCrossTierLogStartOffset(anyList())))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Delete records response was not completed")
      verify(controlPlane, timeout(5000)).advanceCrossTierLogStartOffset(anyList())
      responseData(disklessTopicPartition.topicPartition())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsConsolidatingFailsWithStorageErrorWhenControlPlaneUnavailable(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenThrow(new ControlPlaneUnavailableException("unavailable")))
    assertEquals(Errors.KAFKA_STORAGE_ERROR.code, result.errorCode)
    assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, result.lowWatermark)
  }

  @Test
  def testDeleteRecordsConsolidatingFailsWithUnknownServerErrorWhenCrossTierAdvanceThrows(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenThrow(new ControlPlaneException("boom")))
    assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, result.errorCode)
    assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, result.lowWatermark)
  }

  @Test
  def testDeleteRecordsConsolidatingMapsCrossTierAdvanceErrorToUnknownServerError(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenReturn(util.List.of(
      new AdvanceCrossTierLogStartOffsetResponse(Errors.OFFSET_OUT_OF_RANGE, AdvanceCrossTierLogStartOffsetResponse.NO_OFFSET))))
    assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, result.errorCode)
    assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, result.lowWatermark)
  }

  @Test
  def testDeleteRecordsConsolidatingFailsWhenSuccessfulAdvanceReturnsNoOffset(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenReturn(util.List.of(
      AdvanceCrossTierLogStartOffsetResponse.success(AdvanceCrossTierLogStartOffsetResponse.NO_OFFSET))))
    assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, result.errorCode)
    assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, result.lowWatermark)
  }

  @Test
  def testDeleteRecordsConsolidatingKeepsResultWhenControlPlaneDoesNotTrackPartitionYet(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenReturn(util.List.of(
      AdvanceCrossTierLogStartOffsetResponse.unknownTopicOrPartition())))
    assertEquals(Errors.NONE.code, result.errorCode)
    assertEquals(150L, result.lowWatermark)
  }

  @Test
  def testDeleteRecordsConsolidatingFailsWhenAdvanceResponseCountMismatches(): Unit = {
    val result = deleteRecordsWithAdvanceStub(_.thenReturn(util.List.of()))
    assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, result.errorCode)
  }

  @Test
  def testDeleteRecordsConsolidatingReportsEachPartitionsOwnAdvanceOutcome(): Unit = {
    val disklessTopicPartition2 = new TopicIdPartition(Uuid.randomUuid(), 0, "diskless2")
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.advanceCrossTierLogStartOffset(anyList())).thenAnswer { invocation =>
      val requests = invocation.getArgument[util.List[AdvanceCrossTierLogStartOffsetRequest]](0)
      requests.asScala.map { request =>
        if (request.topicId() == disklessTopicPartition.topicId()) AdvanceCrossTierLogStartOffsetResponse.success(50L)
        else new AdvanceCrossTierLogStartOffsetResponse(Errors.OFFSET_OUT_OF_RANGE, AdvanceCrossTierLogStartOffsetResponse.NO_OFFSET)
      }.asJava
    }
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic(), disklessTopicPartition2.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(
        disklessTopicPartition.topic() -> disklessTopicPartition.topicId(),
        disklessTopicPartition2.topic() -> disklessTopicPartition2.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic(), disklessTopicPartition2.topic()),
    )
    try {
      Seq(disklessTopicPartition, disklessTopicPartition2).foreach { topicIdPartition =>
        setupHybridLeaderPartition(replicaManager, topicIdPartition, localEndOffset = 200L)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicIdPartition.topicPartition()))
          .thenReturn(100L)
      }

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(
          disklessTopicPartition.topicPartition() -> 50L,
          disklessTopicPartition2.topicPartition() -> 60L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(50L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, responseData(disklessTopicPartition2.topicPartition()).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(disklessTopicPartition2.topicPartition()).lowWatermark)
      verify(controlPlane).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsConsolidatingFailsWithUnknownTopicWhenTopicIdIsUnresolved(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 200L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 50L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Delete records response was not completed")
      assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      verify(controlPlane, never()).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierDeleteRecordsSkipsAdvanceWhenHighWatermarkIsUnknown(): Unit = {
    val topicPartition = disklessTopicPartition.topicPartition()
    val controlPlane = mock(classOf[ControlPlane])
    val sharedState = mock(classOf[SharedState])
    when(sharedState.controlPlane()).thenReturn(controlPlane)
    val metadataView = mock(classOf[InklessMetadataView])
    when(metadataView.isConsolidatingDisklessTopic(topicPartition.topic())).thenReturn(true)
    when(metadataView.getTopicId(topicPartition.topic())).thenReturn(disklessTopicPartition.topicId())
    val result = new DeleteRecordsResponseData.DeleteRecordsPartitionResult()
      .setPartitionIndex(topicPartition.partition())
      .setErrorCode(Errors.NONE.code)
      .setLowWatermark(UnifiedLog.UNKNOWN_OFFSET)

    val replacements = CrossTierDeleteRecords.advance(sharedState, metadataView,
      Map(topicPartition -> result), Map(topicPartition -> DeleteRecordsRequest.HIGH_WATERMARK))

    assertTrue(replacements.isEmpty)
    verify(controlPlane, never()).advanceCrossTierLogStartOffset(anyList())
  }

  @Test
  def testDeleteRecordsPureDisklessDoesNotAdvanceCrossTierEarliest(): Unit = {
    // A pure (non-consolidating) diskless topic has no remote tier; its delete must go through the
    // diskless leg only and must not touch the cross-tier earliest.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(150L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      waitUntilTrue(() => responseData.nonEmpty, "Pure diskless delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(150L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
      verify(controlPlane, never()).advanceCrossTierLogStartOffset(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetReturnsCachedValueOnHitWithoutControlPlane(): Unit = {
    // Steady state: a cache hit is served verbatim and the control plane is never consulted -- even
    // for a stale-low value. The cache is monotonic (put only advances), so a stale entry can only ever
    // be too low, which is the safe direction for both reclaim (under-delete) and reads (over-serve).
    // This documents that the accessor deliberately trusts the cache and does not second-guess it.
    val controlPlane = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(120L))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.of(120L),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(controlPlane, never()).listOffsets(anyList())
      verify(cache, never()).put(any(), anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetFallsBackToControlPlaneOnMissAndPopulatesCache(): Unit = {
    // On a cache miss (cold cache -- e.g. this broker is the RLM leader but never served the delete, or
    // the entry TTL-expired) the accessor queries the control-plane cross-tier earliest and writes it
    // through so the next read is a hit.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(anyList()))
      .thenReturn(util.List.of(CpListOffsetsResponse.success(disklessTopicPartition, 0L, 200L)))
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(null.asInstanceOf[java.lang.Long])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.of(200L),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(controlPlane).listOffsets(anyList())
      verify(cache).put(any(), ArgumentMatchers.eq(200L))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetReturnsEmptyWhenControlPlaneThrows(): Unit = {
    // A control-plane query that fails on a cache miss returns empty here; it does not throw. Only the
    // read path (DisklessLeaderEndPoint, the whole-log start) reads this COALESCE'd accessor. On empty it
    // uses the broker-local UnifiedLog.logStartOffset, which on a freshly-rebuilt consolidating leader is
    // the seal, so a read of the surviving remote prefix [X, seal) fails as out-of-range until the control
    // plane recovers. The fetch still completes; it just cannot see that prefix meanwhile. The reclaim
    // floor and become-leader report never touch this accessor: they read the raw
    // crossTierRemoteLogStartOffset and defer while it is unavailable. This test locks in that read-path
    // behavior.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(anyList())).thenThrow(new ControlPlaneException("boom"))
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(null.asInstanceOf[java.lang.Long])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(cache, never()).put(any(), anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetReturnsEmptyWhenControlPlaneReturnsError(): Unit = {
    // An error/negative control-plane response is treated as "unknown" (empty), not as offset -1, and
    // must not poison the cache.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(anyList()))
      .thenReturn(util.List.of(CpListOffsetsResponse.unknownServerError(disklessTopicPartition)))
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(null.asInstanceOf[java.lang.Long])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(cache, never()).put(any(), anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetReturnsEmptyForNonConsolidatingTopic(): Unit = {
    // Metadata-propagation timing: if this broker's metadata view does not (yet) see the topic as
    // consolidating, the accessor short-circuits to empty WITHOUT consulting the cache or the control
    // plane, so callers keep the plain upstream behavior (local log start). This is also what keeps the
    // accessor a no-op for classic / pure-diskless topics.
    val controlPlane = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set.empty, // not seen as consolidating on this broker
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(cache, never()).get(any())
      verify(controlPlane, never()).listOffsets(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetReturnsEmptyWhenTopicIdUnknown(): Unit = {
    // Another metadata-not-yet-propagated flavor: the topic is flagged consolidating but its id is not
    // resolvable yet (ZERO_UUID). Without a topic id the control-plane key cannot be formed, so the
    // accessor returns empty rather than querying with a bogus id.
    val controlPlane = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map.empty, // getTopicId -> ZERO_UUID
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierEarliestOffset(disklessTopicPartition.topicPartition()))
      verify(cache, never()).get(any())
      verify(controlPlane, never()).listOffsets(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierEarliestOffsetIsPerPartitionIndependent(): Unit = {
    // Multi-partition topology (delete-one-partition scenario): a DeleteRecords on ONE partition of a
    // consolidating topic must not move a sibling partition's earliest. The cross-tier earliest is keyed
    // by TopicIdPartition end to end (control-plane query and the write-through cache), so partition 0
    // (advanced to the delete boundary 100) and partition 1 (untouched, still 0) resolve independently on
    // the same broker -- there is no cross-partition leakage and each is cached under its own key.
    val topic = disklessTopicPartition.topic()
    val topicId = disklessTopicPartition.topicId()
    val tp0 = new TopicPartition(topic, 0)
    val tp1 = new TopicPartition(topic, 1)
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(anyList())).thenAnswer { invocation =>
      val reqs = invocation.getArgument(0).asInstanceOf[util.List[CpListOffsetsRequest]]
      val tidp = reqs.get(0).topicIdPartition()
      val offset = if (tidp.partition() == 0) 100L else 0L
      util.List.of(CpListOffsetsResponse.success(tidp, 0L, offset))
    }
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(null.asInstanceOf[java.lang.Long])
    val replicaManager = createReplicaManager(
      List(topic),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(topic -> topicId),
      consolidatingDisklessTopics = Set(topic),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.of(100L), replicaManager.crossTierEarliestOffset(tp0),
        "the deleted partition must resolve to its own advanced boundary")
      assertEquals(OptionalLong.of(0L), replicaManager.crossTierEarliestOffset(tp1),
        "an untouched sibling partition must keep its own earliest, not inherit the deleted one's")
      // Each partition is written through under its own TopicIdPartition key.
      verify(cache).put(ArgumentMatchers.eq(new TopicIdPartition(topicId, 0, topic)), ArgumentMatchers.eq(100L))
      verify(cache).put(ArgumentMatchers.eq(new TopicIdPartition(topicId, 1, topic)), ArgumentMatchers.eq(0L))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierRemoteLogStartOffsetReturnsEmptyWhenRemoteStartUnreported(): Unit = {
    // Data-loss guard (the whole point of the raw accessor): when remote_log_start_offset is NULL the
    // dedicated control-plane read returns empty. The accessor must propagate that (NOT the WAL prune
    // frontier that ListOffsets(EARLIEST) would COALESCE to), so the RLM reclaim floor / become-leader
    // report defer instead of inferring a value that could over-reclaim still-live remote segments.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.getCrossTierLogStart(any())).thenReturn(OptionalLong.empty())
    val cache = mock(classOf[CrossTierLogStartCache])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierRemoteLogStartOffset(disklessTopicPartition.topicPartition()))
      // The raw accessor bypasses the shared cross-tier cache: that cache is also populated by
      // ListOffsets(EARLIEST) read-throughs and can therefore hold a COALESCE'd frontier value.
      verify(cache, never()).get(any())
      verify(cache, never()).put(any(), anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierRemoteLogStartOffsetReturnsReportedValue(): Unit = {
    // Once the control plane has initialized a remote start, the accessor returns it verbatim while
    // continuing to bypass the shared cache.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.getCrossTierLogStart(any())).thenReturn(OptionalLong.of(150L))
    val cache = mock(classOf[CrossTierLogStartCache])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      crossTierLogStartCache = Some(cache),
    )
    try {
      assertEquals(OptionalLong.of(150L),
        replicaManager.crossTierRemoteLogStartOffset(disklessTopicPartition.topicPartition()))
      verify(cache, never()).get(any())
      verify(cache, never()).put(any(), anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierRemoteLogStartOffsetReturnsEmptyForNonConsolidatingTopic(): Unit = {
    // Short-circuits to empty without touching the control plane for classic / pure-diskless topics.
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set.empty,
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierRemoteLogStartOffset(disklessTopicPartition.topicPartition()))
      verify(controlPlane, never()).getCrossTierLogStart(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierRemoteLogStartOffsetReturnsEmptyWhenControlPlaneThrows(): Unit = {
    // A control-plane outage in the reclaim window yields empty (not an exception); the RLM then defers
    // its become-leader report and remote expiration rather than using the local seal.
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.getCrossTierLogStart(any())).thenThrow(new ControlPlaneException("boom"))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierRemoteLogStartOffset(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testCrossTierRemoteLogStartOffsetReturnsEmptyWithoutSharedState(): Unit = {
    // Without inkless shared state (non-inkless broker) the accessor short-circuits to empty without
    // touching the control plane, so the RLM keeps the plain upstream local-log-start reclaim floor.
    // Mirrors testIsConsolidatingDisklessPartitionFalseWithoutSharedState for symmetry.
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List.empty,
      controlPlane = Some(controlPlane),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      inklessSharedStateEnabled = false,
    )
    try {
      assertEquals(OptionalLong.empty(),
        replicaManager.crossTierRemoteLogStartOffset(disklessTopicPartition.topicPartition()))
      verify(controlPlane, never()).getCrossTierLogStart(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testIsConsolidatingDisklessPartitionReflectsMetadataView(): Unit = {
    // The RLM reclaim-floor fail-safe keys off this accessor; it must be true exactly for consolidating
    // diskless topics (so they never fall back to the local seal) and false for classic/pure-diskless.
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    )
    try {
      assertTrue(replicaManager.isConsolidatingDisklessPartition(disklessTopicPartition.topicPartition()))
      assertFalse(replicaManager.isConsolidatingDisklessPartition(new TopicPartition("classic", 0)))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testIsConsolidatingDisklessPartitionFalseWithoutSharedState(): Unit = {
    // Without inkless shared state (non-inkless broker) the accessor must be false so the RLM keeps the
    // plain upstream local-log-start reclaim floor.
    val replicaManager = createReplicaManager(
      List.empty,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      inklessSharedStateEnabled = false,
    )
    try {
      assertFalse(replicaManager.isConsolidatingDisklessPartition(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsHybridDoesNotDeleteDisklessWhenLocalDeleteFails(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> 150L),
        responseCallback = response => responseData = response,
      )

      assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(DeleteRecordsResponse.INVALID_LOW_WATERMARK, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      verify(controlPlane, never()).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testDeleteRecordsHybridHighWatermarkDeletesLocalThenDiskless(): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.deleteRecords(anyList())).thenReturn(util.List.of(CpDeleteRecordsResponse.success(200L)))
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(controlPlane),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)
      @volatile var responseData: Map[TopicPartition, DeleteRecordsResponseData.DeleteRecordsPartitionResult] = Map.empty
      replicaManager.deleteRecords(
        timeout = 0L,
        offsetPerPartition = Map(disklessTopicPartition.topicPartition() -> DeleteRecordsRequest.HIGH_WATERMARK),
        responseCallback = response => responseData = response,
      )
      waitUntilTrue(() => responseData.nonEmpty, "HIGH_WATERMARK hybrid delete records response was not completed")
      assertEquals(Errors.NONE.code, responseData(disklessTopicPartition.topicPartition()).errorCode)
      assertEquals(200L, responseData(disklessTopicPartition.topicPartition()).lowWatermark)
      // Local log should be deleted up to classicToDisklessStartOffset (not HIGH_WATERMARK)
      assertEquals(101L, partition.localLogOrException.logStartOffset)
      verify(controlPlane, timeout(5000)).deleteRecords(anyList())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessBelowStartOffsetReadsFromClassicLogWhenManagedReplicasEnabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    // Given managed replicas enabled
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp), disklessManagedReplicasEnabled = true))
    try {
      // Given a diskless topic with classicToDisklessStartOffset = 100
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition())).thenReturn(100L)

      // Given a classic log read result for offsets below diskless start offset
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      // When fetching messages below the diskless start offset
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request is served from the unified log and not from diskless fetch handler
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(cp, never()).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchDisklessBelowStartOffsetFailsWhenManagedReplicasDisabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    // Given managed replicas are disabled
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = false,
    ))
      
    try {
      // Given a diskless topic with classicToDisklessStartOffset = 100
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition())).thenReturn(100L)

      // When fetching messages below the diskless start offset
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request fails
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.INVALID_REQUEST, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(cp, never()).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchDisklessSwitchPendingReadsFromClassicLogWhenManagedReplicasEnabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp), disklessManagedReplicasEnabled = true))

    try {
      // Given a diskless topic with classicToDisklessStartOffset = -2 (switch pending)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request is served from the unified log (classic path) because switch is still pending
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(cp, never()).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchDisklessSwitchPendingFailsWhenManagedReplicasDisabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = false,
    ))

    try {
      // Given a diskless topic with classicToDisklessStartOffset = -2 (switch pending)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request fails because managed replicas are disabled and data is still in UnifiedLog
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.INVALID_REQUEST, responseData(disklessTopicPartition).error)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(cp, never()).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchFullDisklessTopicRoutesDiskless(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(110L)
    when(findBatchResponse.estimatedByteSize(50L)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
    ))
    try {
      // Given a full diskless topic with classicToDisklessStartOffset = -1 (never switched)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request is served from diskless path (not from UnifiedLog)
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchFullDisklessTopicWithLegacyRequestPreservesZeroUuidInResponse(): Unit = {
    // Legacy fetch versions (<13) omit the topic ID, so the request key carries Uuid.ZERO_UUID
    // while the actual topic has a real ID. The diskless read must resolve the real ID
    // internally, but the response must echo back the client's original (zero-UUID) key so
    // fetch-session bookkeeping in KafkaApis/FetchSession can find its request data (KC-353).
    val zeroUuidTopicIdPartition = new TopicIdPartition(Uuid.ZERO_UUID, disklessTopicPartition.topicPartition())
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(110L)
    when(findBatchResponse.estimatedByteSize(50L)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      // Simulate a legacy (v7-v12) fetch request, which never carries topic IDs.
      val fetchInfos = Seq(
        zeroUuidTopicIdPartition -> new PartitionData(Uuid.ZERO_UUID, 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the response is keyed with the client's original zero-UUID partition, not the
      // internally resolved topic ID, even though the diskless read used the resolved ID.
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NONE, responseData(zeroUuidTopicIdPartition).error)
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchFailDisklessWhenFromReplicaAndUnmanagedReplicas(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    // Given a topic partition that is fully diskless (never switched) and managed replicas are disabled
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = false))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      val fetchParams = new FetchParams(
        1, 1L, // follower fetch
        10L, 100, 200, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 10L, 0L, 123, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }

      // When we try to fetch messages from the diskless topic partition with a follower fetch,
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then we should get an immediate empty response.
      assertNotNull(responseData)
      assertEquals(0, responseData.size)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @ParameterizedTest(name = "testFetchDisklessAtOrAboveStartOffsetUsesDiskless with managedReplicasEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testFetchDisklessAtOrAboveClassicToDisklessStartOffset(managedReplicasEnabled: Boolean): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(110L)
    when(findBatchResponse.estimatedByteSize(100L)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = managedReplicasEnabled,
    ))
    try {
      // Given a diskless topic with classicToDisklessStartOffset = 100
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition())).thenReturn(100L)

      // When fetching messages at the diskless start offset
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 100L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // Then the request is served from diskless fetch handler and not from the unified log
      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
      verify(cp, times(1)).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  private val partitionRateWindowMs = 60000L

  private def partitionRateGauge(name: String, tags: String): Number = {
    val mbeanName = s"kafka.server:type=ReplicaManager,name=$name" + (if (tags.isEmpty) "" else s",$tags")
    KafkaYammerMetrics.defaultRegistry.allMetrics.asScala
      .collectFirst { case (n, g: com.yammer.metrics.core.Gauge[_]) if n.getMBeanName == mbeanName => g.value().asInstanceOf[Number] }
      .getOrElse(fail(s"Gauge $mbeanName is not registered"))
  }

  private def snapshotPartitionRatesOverOneWindow(replicaManager: ReplicaManager)(traffic: => Unit): Unit = {
    traffic
    time.sleep(partitionRateWindowMs)
    replicaManager.partitionRateTracker.snapshot()
  }

  private def stubHostedDisklessPartitions(replicaManager: ReplicaManager, tps: TopicIdPartition*): Unit =
    when(replicaManager.inklessMetadataView().getDisklessReplicaCount(replicaManager.config.brokerId)).thenReturn(tps.size)

  @ParameterizedTest(name = "testRecordClientBytesInByTopicType with diskless: {0}")
  @ValueSource(booleans = Array(true, false))
  def testRecordClientBytesInByTopicType(diskless: Boolean): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      stubHostedDisklessPartitions(replicaManager, disklessTopicPartition)
      addLeaderOrFollowerPartition(replicaManager, classicTopicPartition.topicPartition, isLeader = true)
      val tp = if (diskless) disklessTopicPartition else classicTopicPartition
      snapshotPartitionRatesOverOneWindow(replicaManager) {
        replicaManager.recordClientBytesIn(tp.topicPartition, RECORDS.sizeInBytes)
      }

      val tags = if (diskless) "topicType=diskless" else "topicType=classic"
      assertEquals(1L, partitionRateGauge("ActivePartitionsBytesIn", tags).longValue)
      assertEquals(RECORDS.sizeInBytes * 1000.0 / partitionRateWindowMs, partitionRateGauge("PartitionBytesInRateSum", tags).doubleValue, 1e-9)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testRecordClientBytesOutDisklessHasNoRole(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      stubHostedDisklessPartitions(replicaManager, disklessTopicPartition)
      snapshotPartitionRatesOverOneWindow(replicaManager) {
        replicaManager.recordClientBytesOut(disklessTopicPartition.topicPartition, RECORDS.sizeInBytes)
      }

      val tags = "topicType=diskless"
      assertEquals(1L, partitionRateGauge("ActivePartitionsBytesOut", tags).longValue)
      assertEquals(RECORDS.sizeInBytes * 1000.0 / partitionRateWindowMs, partitionRateGauge("PartitionBytesOutRateSum", tags).doubleValue, 1e-9)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  private def addLeaderOrFollowerPartition(replicaManager: ReplicaManager, tp: TopicPartition, isLeader: Boolean): Partition = {
    val partition = mock(classOf[Partition])
    when(partition.topicPartition).thenReturn(tp)
    when(partition.topic).thenReturn(tp.topic)
    when(partition.isLeader).thenReturn(isLeader)
    when(partition.leaderLogIfLocal).thenReturn(if (isLeader) Some(mock(classOf[UnifiedLog])) else None)
    replicaManager.addOnlinePartition(tp, partition)
    partition
  }

  @ParameterizedTest(name = "testRecordClientBytesOutClassicRole with isLeader: {0}")
  @ValueSource(booleans = Array(true, false))
  def testRecordClientBytesOutClassicRole(isLeader: Boolean): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      addLeaderOrFollowerPartition(replicaManager, classicTopicPartition.topicPartition, isLeader)
      snapshotPartitionRatesOverOneWindow(replicaManager) {
        replicaManager.recordClientBytesOut(classicTopicPartition.topicPartition, RECORDS.sizeInBytes)
      }

      val tags = "topicType=classic"
      assertEquals(if (isLeader) 1L else 0L, partitionRateGauge("ActivePartitionsBytesOut", s"$tags,role=leader").longValue)
      assertEquals(if (isLeader) 0L else 1L, partitionRateGauge("ActivePartitionsBytesOut", s"$tags,role=follower").longValue)
      assertEquals(RECORDS.sizeInBytes * 1000.0 / partitionRateWindowMs, partitionRateGauge("PartitionBytesOutRateSum", tags).doubleValue, 1e-9)
      assertEquals(if (isLeader) 1 else 0, partitionRateGauge("HostedPartitions", "topicType=classic").intValue)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testRecordClientBytesSkipsInternalTopicsAndPartitionsNotHosted(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val internal = new TopicPartition("__consumer_offsets", 0)
      addLeaderOrFollowerPartition(replicaManager, internal, isLeader = true)
      snapshotPartitionRatesOverOneWindow(replicaManager) {
        replicaManager.recordClientBytesIn(internal, RECORDS.sizeInBytes)
        replicaManager.recordClientBytesOut(internal, RECORDS.sizeInBytes)
        // This broker doesn't host the classic partition.
        replicaManager.recordClientBytesOut(classicTopicPartition.topicPartition, RECORDS.sizeInBytes)
      }

      val tags = "topicType=classic"
      assertEquals(0L, partitionRateGauge("ActivePartitionsBytesIn", tags).longValue)
      assertEquals(0L, partitionRateGauge("ActivePartitionsBytesOut", s"$tags,role=leader").longValue)
      assertEquals(0L, partitionRateGauge("ActivePartitionsBytesOut", s"$tags,role=follower").longValue)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testPartitionRateHostedPartitionsExcludeInternalAndDisklessTopics(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      addLeaderOrFollowerPartition(replicaManager, new TopicPartition("classic", 0), isLeader = true)
      addLeaderOrFollowerPartition(replicaManager, new TopicPartition("classic", 1), isLeader = false)
      addLeaderOrFollowerPartition(replicaManager, new TopicPartition("__consumer_offsets", 0), isLeader = true)
      addLeaderOrFollowerPartition(replicaManager, disklessTopicPartition.topicPartition, isLeader = true)
      stubHostedDisklessPartitions(replicaManager, disklessTopicPartition)

      replicaManager.partitionRateTracker.snapshot()

      assertEquals(1, partitionRateGauge("HostedPartitions", "topicType=classic").intValue)
      assertEquals(1, partitionRateGauge("HostedPartitions", "topicType=diskless").intValue)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testShutdownRemovesPartitionRateMetrics(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    assertNotNull(partitionRateGauge("HostedPartitions", "topicType=classic"))
    replicaManager.shutdown(checkpointHW = false)

    val registered = KafkaYammerMetrics.defaultRegistry.allMetrics.keySet.asScala
      .exists(n => n.getMBeanName.matches("kafka\\.server:type=ReplicaManager,name=(PartitionBytes|PartitionsByBytes|ActivePartitionsBytes|HostedPartitions).*"))
    assertFalse(registered)
  }

  private def stubConsolidatingPartitionWithLocalLeo(replicaManager: ReplicaManager,
                                                     localLeo: Long,
                                                     localHighWatermark: Option[Long] = None,
                                                     localLogStartOffset: Long = 0L): Unit = {
    stubConsolidatingPartitionWithLocalLeoFor(
      replicaManager, disklessTopicPartition, localLeo, localHighWatermark, localLogStartOffset)
  }

  // A switched partition in phase 2 of the classic-to-diskless switch has no local log below the seal,
  // so callers that commit a seal and read below it pass the seal as localLogStartOffset.
  private def stubConsolidatingPartitionWithLocalLeoFor(replicaManager: ReplicaManager,
                                                        tp: TopicIdPartition,
                                                        localLeo: Long,
                                                        localHighWatermark: Option[Long] = None,
                                                        localLogStartOffset: Long): Unit = {
    val mockPartition = mock(classOf[Partition])
    val mockLog = mock(classOf[UnifiedLog])
    when(mockLog.logEndOffset).thenReturn(localLeo)
    when(mockLog.highWatermark).thenReturn(localHighWatermark.getOrElse(localLeo))
    when(mockLog.localLogStartOffset).thenReturn(localLogStartOffset)
    when(mockPartition.log).thenReturn(Some(mockLog))
    doReturn(Right(mockPartition)).when(replicaManager).getPartitionOrError(
      ArgumentMatchers.eq(tp.topicPartition()))
  }

  // Like stubConsolidatingPartitionWithLocalLeoFor but also pins leadership (the read-path
  // cross-tier-earliest guard only fires for followers) and localLogStartOffset.
  private def stubConsolidatingPartitionWithLogStart(replicaManager: ReplicaManager,
                                                     tp: TopicIdPartition,
                                                     localLeo: Long,
                                                     isLeader: Boolean,
                                                     localLogStartOffset: Long,
                                                     localHighWatermark: Option[Long] = None,
                                                     logStartOffset: Long = 0L): Unit = {
    val mockPartition = mock(classOf[Partition])
    val mockLog = mock(classOf[UnifiedLog])
    when(mockLog.logStartOffset).thenReturn(logStartOffset)
    when(mockLog.logEndOffset).thenReturn(localLeo)
    when(mockLog.highWatermark).thenReturn(localHighWatermark.getOrElse(localLeo))
    when(mockLog.localLogStartOffset).thenReturn(localLogStartOffset)
    when(mockPartition.log).thenReturn(Some(mockLog))
    when(mockPartition.isLeader).thenReturn(isLeader)
    doReturn(Right(mockPartition)).when(replicaManager).getPartitionOrError(
      ArgumentMatchers.eq(tp.topicPartition()))
  }

  private def stubConsolidatingPartitionWithoutLocalLog(replicaManager: ReplicaManager): Unit = {
    val mockPartition = mock(classOf[Partition])
    when(mockPartition.log).thenReturn(None)
    doReturn(Right(mockPartition)).when(replicaManager).getPartitionOrError(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
  }

  private def stubConsolidatingPartitionAsError(replicaManager: ReplicaManager, error: Errors): Unit = {
    doReturn(Left(error)).when(replicaManager).getPartitionOrError(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
  }

  private def waitForFetchResponse(responseData: => Map[TopicIdPartition, FetchPartitionData]): Unit = {
    TestUtils.waitUntilTrue(() => responseData != null, "Expected fetch response", 10_000)
  }

  private def yammerMeterCount(name: String): Long = {
    KafkaYammerMetrics.defaultRegistry.allMetrics.asScala
      .collectFirst { case (n, m: com.yammer.metrics.core.Meter) if n.getMBeanName.endsWith(name) => m.count() }
      .getOrElse(0L)
  }

  @Test
  def testFetchConsolidatingDisklessBelowLocalLeoReadsFromUnifiedLogWhenManagedReplicasEnabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 200L, localLogStartOffset = 100L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // A leader whose local log still holds the classic prefix [0, 100) answers a read at offset 50 with
  // the given local records through the real readFromLog. The high watermark sits on a newer segment,
  // so a parked fetch completes on its first check.
  private def stubLeaderReadingLocalClassicPrefix(replicaManager: ReplicaManager,
                                                  records: Records = RECORDS): Unit = {
    val mockLog = mock(classOf[UnifiedLog])
    when(mockLog.logEndOffset).thenReturn(200L)
    when(mockLog.highWatermark).thenReturn(200L)
    when(mockLog.localLogStartOffset).thenReturn(0L)
    when(mockLog.remoteLogEnabled()).thenReturn(true)
    when(mockLog.config).thenReturn(createLogConfig(remoteLogStorageEnable = true))
    val mockPartition = mock(classOf[Partition])
    when(mockPartition.log).thenReturn(Some(mockLog))
    when(mockPartition.isLeader).thenReturn(true)
    when(mockPartition.topicId).thenReturn(Some(disklessTopicPartition.topicId()))
    when(mockPartition.localLogWithEpochOrThrow(any(), anyBoolean())).thenReturn(mockLog)
    when(mockPartition.fetchRecords(any(), any(), anyLong(), anyInt(), anyBoolean(), anyBoolean(), anyBoolean()))
      .thenReturn(new LogReadInfo(
        new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), records),
        Optional.empty(), 200L, 0L, 200L, 200L))
    val endOffsetMetadata = new LogOffsetMetadata(200L, 100L, 0)
    when(mockPartition.fetchOffsetSnapshot(any(), anyBoolean()))
      .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
    doReturn(Right(mockPartition)).when(replicaManager)
      .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
    doReturn(mockPartition).when(replicaManager)
      .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
  }

  // Phase 2 of the classic-to-diskless switch trusts only the remote copy of the classic prefix. The
  // guard checks what the read returned, so it also refuses a fetch that parked in phase 1 when
  // DelayedFetch completes it in phase 2.
  @ParameterizedTest
  @CsvSource(Array("true, false", "true, true", "false, false", "false, true"))
  def testReadFromLogRejectsLocalClassicPrefixOnlyInPhaseTwo(classicPrefixInRemoteStorage: Boolean,
                                                             readFromPurgatory: Boolean): Unit = {
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic())))
    try {
      val tp = disklessTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(100L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(classicPrefixInRemoteStorage)
      stubLeaderReadingLocalClassicPrefix(replicaManager)

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )
      val result = replicaManager.readFromLog(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, readFromPurgatory)
        .head._2

      if (classicPrefixInRemoteStorage) {
        assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, result.error)
        assertEquals(MemoryRecords.EMPTY, result.info.records)
        assertTrue(replicaManager.isClassicPrefixDeletionDeferred(tp),
          "A refused read retries the deletion, for a log that a log directory move promoted")
      } else {
        assertEquals(Errors.NONE, result.error)
        assertEquals(RECORDS, result.info.records)
        assertFalse(replicaManager.isClassicPrefixDeletionDeferred(tp))
      }
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // A follower that started consolidating on a release that didn't wait for phase 2 of the
  // classic-to-diskless switch has a segment that spans the seal, and forced deletion can't remove it. Consumers read that part of the prefix from
  // remote storage once this broker's remote log metadata covers it.
  @ParameterizedTest
  @CsvSource(Array("true, true", "true, false", "false, true"))
  def testReadFromLogServesCoveredLocalClassicPrefixToConsumersFromRemoteStorage(fromConsumer: Boolean,
                                                                                 coveredByRemoteStorage: Boolean): Unit = {
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()),
      remoteLogManager = Some(mock(classOf[RemoteLogManager]))))
    try {
      val tp = disklessTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(100L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
      stubLeaderReadingLocalClassicPrefix(replicaManager)
      val log = replicaManager.getPartitionOrException(tp).log.get
      when(log.highestOffsetInRemoteStorage).thenReturn(if (coveredByRemoteStorage) 99L else 49L)

      val fetchParams =
        if (fromConsumer) new FetchParams(FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 1024,
          FetchIsolation.HIGH_WATERMARK, Optional.empty())
        else new FetchParams(2, 1L, 0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )
      val result = replicaManager.readFromLog(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, readFromPurgatory = false)
        .head._2

      assertEquals(MemoryRecords.EMPTY, result.info.records)
      if (fromConsumer && coveredByRemoteStorage) {
        assertEquals(Errors.NONE, result.error)
        assertTrue(result.info.delayedRemoteStorageFetch.isPresent)
        assertEquals(50L, result.info.delayedRemoteStorageFetch.get.fetchInfo.fetchOffset)
        // The read ends at the seal, because a remote segment can hold discarded records past it.
        assertEquals(OptionalLong.of(100L), result.info.delayedRemoteStorageFetch.get.upperBoundOffset)
      } else {
        assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, result.error)
        assertFalse(result.info.delayedRemoteStorageFetch.isPresent)
      }
      assertTrue(replicaManager.isClassicPrefixDeletionDeferred(tp))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // In phase 1 of the classic-to-diskless switch, the part of the classic prefix below the local log
  // start offset is already in remote storage. A remote segment can hold discarded records past the
  // seal, so the tiered read carries the seal as its upper bound in phase 1 too.
  @Test
  def testReadFromLogBoundsTieredReadAtTheSealInPhaseOne(): Unit = {
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()),
      remoteLogManager = Some(mock(classOf[RemoteLogManager]))))
    try {
      val tp = disklessTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(100L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(false)
      stubLeaderReadingLocalClassicPrefix(replicaManager)
      val partition = replicaManager.getPartitionOrException(tp)
      when(partition.log.get.localLogStartOffset).thenReturn(60L)
      when(partition.fetchRecords(any(), any(), anyLong(), anyInt(), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenThrow(new OffsetOutOfRangeException("Received request for offset 50 below the local log start offset 60"))

      val fetchParams = new FetchParams(FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )
      val result = replicaManager.readFromLog(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, readFromPurgatory = false)
        .head._2

      assertEquals(Errors.NONE, result.error)
      assertTrue(result.info.delayedRemoteStorageFetch.isPresent)
      assertEquals(OptionalLong.of(100L), result.info.delayedRemoteStorageFetch.get.upperBoundOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The local read would reach the high watermark below minBytes, so without the refusal the
  // consolidating path would stitch a diskless supplement onto the local prefix. A read that returns
  // nothing passes the refusal, and a supplement from the local log end offset would skip the rest
  // of the prefix.
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testFetchSwitchedPartitionInPhaseTwoRejectsReadOfLocalClassicPrefix(localReadReturnsRecords: Boolean): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      val tp = disklessTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(100L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
      stubLeaderReadingLocalClassicPrefix(replicaManager,
        if (localReadReturnsRecords) RECORDS else MemoryRecords.EMPTY)

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        1000L, 1024 * 1024, 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      val expectedError = if (localReadReturnsRecords) Errors.NOT_LEADER_OR_FOLLOWER else Errors.NONE
      assertEquals(expectedError, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // The future log copies the prefix from the current log, so the flag commit's deletion misses it.
  // The read path refuses the prefix on either log, so promotion waits only for the future log to catch
  // up with the current log's deletion.
  @Test
  def testShouldDelayFutureReplicaPromotionWhileFutureLogHoldsLocalClassicPrefix(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val tp = disklessTopicPartition.topicPartition()
      val seal = 10L
      when(replicaManager.inklessMetadataView().isDisklessTopic(tp.topic)).thenReturn(true)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(seal)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

      def partitionWithLogs(currentLocalLogStartOffset: Long,
                            futureLocalLogStartOffset: Long,
                            futureLogEndOffset: Long = seal): (Partition, UnifiedLog) = {
        val currentLog = mock(classOf[UnifiedLog])
        when(currentLog.logEndOffset).thenReturn(seal)
        when(currentLog.localLogStartOffset).thenReturn(currentLocalLogStartOffset)
        when(currentLog.highestOffsetInRemoteStorage).thenReturn(seal - 1)
        val futureLog = mock(classOf[UnifiedLog])
        when(futureLog.remoteLogEnabled()).thenReturn(true)
        when(futureLog.config).thenReturn(createLogConfig(remoteLogStorageEnable = true))
        when(futureLog.logEndOffset).thenReturn(futureLogEndOffset)
        when(futureLog.localLogStartOffset).thenReturn(futureLocalLogStartOffset)
        val partition = mock(classOf[Partition])
        when(partition.topicPartition).thenReturn(tp)
        when(partition.log).thenReturn(Some(currentLog))
        when(partition.futureLog).thenReturn(Some(futureLog))
        (partition, futureLog)
      }

      val (deleted, deletedFutureLog) = partitionWithLogs(currentLocalLogStartOffset = seal, futureLocalLogStartOffset = seal)
      assertFalse(replicaManager.shouldDelayFutureReplicaPromotion(deleted))
      verify(deletedFutureLog).updateHighestOffsetInRemoteStorage(seal - 1)
      verify(deletedFutureLog).forceDeleteLocalSegmentsBelow(seal)

      val (futureOnly, _) = partitionWithLogs(currentLocalLogStartOffset = seal, futureLocalLogStartOffset = 0L)
      assertTrue(replicaManager.shouldDelayFutureReplicaPromotion(futureOnly),
        "The future log holds prefix records that the current log serves from remote storage")

      val (both, _) = partitionWithLogs(currentLocalLogStartOffset = 0L, futureLocalLogStartOffset = 0L)
      assertFalse(replicaManager.shouldDelayFutureReplicaPromotion(both),
        "Reads of the prefix already fail on the current log")

      val (behind, behindFutureLog) = partitionWithLogs(currentLocalLogStartOffset = seal,
        futureLocalLogStartOffset = 0L, futureLogEndOffset = seal - 5)
      assertFalse(replicaManager.shouldDelayFutureReplicaPromotion(behind), "A future log that lags can't be promoted")
      verify(behindFutureLog, never()).forceDeleteLocalSegmentsBelow(anyLong())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // A log directory move that spans the flag commit copies the prefix first and the diskless suffix
  // after it. Forced deletion can remove the future log's prefix only if the suffix starts a new segment.
  @Test
  def testLogDirectoryMoveAcrossFlagCommitRollsFutureLogAtSeal(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    val futureLog = UnifiedLog.create(TestUtils.randomPartitionLogDir(TestUtils.tempDir()),
      createLogConfig(remoteLogStorageEnable = true), 0L, 0L, time.scheduler, new BrokerTopicStats(false), time,
      5 * 60 * 1000, new ProducerStateManagerConfig(TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT, false),
      TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT, new LogDirFailureChannel(10), true, Optional.empty[Uuid](),
      new ConcurrentHashMap[String, Integer], true, LogOffsetsListener.NO_OP_OFFSETS_LISTENER)
    try {
      val tp = disklessTopicPartition.topicPartition()
      val seal = 10L
      val logEndOffset = seal + 5
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(seal)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
      val currentLog = mock(classOf[UnifiedLog])
      when(currentLog.logEndOffset).thenReturn(logEndOffset)
      when(currentLog.localLogStartOffset).thenReturn(seal)
      when(currentLog.highestOffsetInRemoteStorage).thenReturn(seal - 1)
      val partition = mock(classOf[Partition])
      when(partition.topicPartition).thenReturn(tp)
      when(partition.log).thenReturn(Some(currentLog))
      when(partition.futureLog).thenReturn(Some(futureLog))

      futureLog.appendAsFollower(TestUtils.records((0L until seal).map(i => new SimpleRecord(s"classic-$i".getBytes)),
        baseOffset = 0L, partitionLeaderEpoch = 0), 0)
      replicaManager.maybeRollFutureLogAtSeal(partition, seal)
      futureLog.appendAsFollower(TestUtils.records((seal until logEndOffset).map(i => new SimpleRecord(s"diskless-$i".getBytes)),
        baseOffset = seal, partitionLeaderEpoch = 1), 1)

      assertFalse(replicaManager.shouldDelayFutureReplicaPromotion(partition))
      assertEquals(seal, futureLog.localLogStartOffset)
      assertEquals(0L, futureLog.logStartOffset)
    } finally {
      futureLog.close()
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The metadata transformer can route an older consumer (no rackId -> empty clientMetadata) to a
  // follower whose local logStartOffset is frozen at the classic-to-diskless seal. DeleteRecords /
  // retention only advance the control-plane cross-tier earliest, so a fetch below it must be rejected
  // as OFFSET_OUT_OF_RANGE (consumer then resets via ListOffsets(EARLIEST)) instead of serving
  // logically-deleted records from the follower's stale local log.
  @Test
  def testFetchConsolidatingRejectsFollowerReadBelowCrossTierEarliest(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(100L))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = false,
        localLogStartOffset = 100L)

      // Older consumer: replicaId = -1 and empty clientMetadata.
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // A cache miss on a follower fetch must not hold a request handler while the control plane stalls, and
  // the cached earliest still rejects a read below it.
  @Test
  def testFetchConsolidatingFollowerCacheMissDoesNotExhaustRequestHandlers(): Unit = {
    val handlers = 8 // the num.io.threads default
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val lookupEntered = new CountDownLatch(1)
    val releaseLookup = new CountDownLatch(1)
    val cp = mock(classOf[ControlPlane])
    when(cp.listOffsets(anyList())).thenAnswer { _ =>
      lookupEntered.countDown()
      releaseLookup.await()
      util.List.of(CpListOffsetsResponse.success(disklessTopicPartition, 0L, 100L))
    }
    val cache = new CaffeineCrossTierLogStartCache(Duration.ofMinutes(1))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    val requestHandlers = Executors.newFixedThreadPool(handlers)
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = false,
        localLogStartOffset = 100L)
      doAnswer { invocation =>
        invocation.getArgument[Seq[(TopicIdPartition, PartitionData)]](1).map { case (tp, _) =>
          tp -> new LogReadResult(
            new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
            Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE)
        }
      }.when(replicaManager).readFromLog(any(), any(), any(), any())

      def fetchAt50(tp: TopicIdPartition): Map[TopicIdPartition, FetchPartitionData] = {
        val fetchParams = new FetchParams(-1, -1L, 0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty())
        val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
        val response = new CompletableFuture[Map[TopicIdPartition, FetchPartitionData]]()
        replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
          (r: Seq[(TopicIdPartition, FetchPartitionData)]) => response.complete(r.toMap))
        response.get(30, TimeUnit.SECONDS)
      }
      def fetchBelowEarliest() = fetchAt50(disklessTopicPartition)

      val fetches = (1 to handlers).map(_ => requestHandlers.submit(() => fetchBelowEarliest()))
      assertTrue(lookupEntered.await(30, TimeUnit.SECONDS), "the cache miss should start a control plane lookup")

      // Unrelated classic traffic must still progress while the lookup is blocked.
      val classicTp = new TopicIdPartition(Uuid.randomUuid(), 0, "classic-topic")
      val unrelated = requestHandlers.submit(() => fetchAt50(classicTp))
      assertEquals(RECORDS, unrelated.get(30, TimeUnit.SECONDS)(classicTp).records)
      // An unknown earliest is served from the local log.
      fetches.foreach(f => assertEquals(RECORDS, f.get(30, TimeUnit.SECONDS)(disklessTopicPartition).records))

      releaseLookup.countDown()
      waitUntilTrue(() => cache.get(disklessTopicPartition) != null, "Expected the refresh to fill the cache")
      val rejected = fetchBelowEarliest()
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, rejected(disklessTopicPartition).error)
    } finally {
      releaseLookup.countDown()
      requestHandlers.shutdownNow()
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      cache.close()
    }
  }

  // At or above the cross-tier earliest the follower read is legitimate and served from the local log.
  @Test
  def testFetchConsolidatingServesFollowerReadAtOrAboveCrossTierEarliest(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(50L))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = false,
        localLogStartOffset = 100L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      // fetchOffset (50) == cross-tier earliest (50): not below, so the read proceeds.
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // The leader's own local logStartOffset already advanced with DeleteRecords/retention, so the guard
  // is scoped to followers: a leader read below the cross-tier earliest is served from local without
  // even consulting the cross-tier earliest.
  @Test
  def testFetchConsolidatingLeaderReadNotGatedByCrossTierEarliest(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    // Would reject offset 50 if consulted -- it must not be.
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(100L))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = true,
        localLogStartOffset = 100L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(cache, never()).get(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // A modern consumer (non-empty clientMetadata) is served from the follower's local log too: once the
  // transformer points it at a non-leader replica, allowReplica is true for it. So the guard must reject
  // its below-earliest reads exactly like an older consumer's, not just pre-KIP-392 ones.
  @Test
  def testFetchConsolidatingRejectsModernFollowerReadBelowCrossTierEarliest(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(100L))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = false,
        localLogStartOffset = 100L)

      // Modern consumer: non-empty clientMetadata (rackId present).
      val clientMetadata = new DefaultClientMetadata(
        "rack-a", "client-id", InetAddress.getLoopbackAddress(), KafkaPrincipal.ANONYMOUS, "PLAINTEXT")
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.of(clientMetadata)
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // Fail-open: when the cross-tier earliest is unavailable (cache miss + control plane returns nothing,
  // e.g. a control-plane outage), the guard does not reject. The cache is only ever stale-low, so the
  // worst case is a few logically-deleted records survive until the earliest resolves -- preferable to
  // spuriously failing legitimate reads.
  @Test
  def testFetchConsolidatingServesFollowerReadWhenCrossTierEarliestUnavailable(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val cache = mock(classOf[CrossTierLogStartCache])
    // Cache miss; control-plane listOffsets left unstubbed -> returns null -> earliest resolves empty.
    when(cache.get(any())).thenReturn(null.asInstanceOf[java.lang.Long])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLogStart(replicaManager, disklessTopicPartition, localLeo = 200L, isLeader = false,
        localLogStartOffset = 100L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // When local log has data but below minBytes and diskless data is available, the fetch must
  // respond immediately (merged local+diskless) without parking in the delayed-fetch purgatory.
  @Test
  def testFetchConsolidatingSupplementRespondsWithoutDelayWhenDisklessDataAvailable(): Unit = {
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "supplement".getBytes())
    )
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        500L, 0L,
        supplementRecords,
        Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    var localFileRecords: FileRecords = null
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      // Stub fetchOffsetSnapshot so DelayedFetch.tryComplete doesn't NPE if the request parks
      // on a build without the supplement.
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // Local read reaches the LEO (batch ends at offset 100), so the supplement fires.
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      // Large minBytes + large maxWaitMs: WITHOUT the supplement this request would park in the
      // purgatory and wait the full 30s. WITH the supplement it must respond immediately.
      val maxWaitMs = 30000L
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        maxWaitMs,
        RECORDS.sizeInBytes + 1, // minBytes > local-only size
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // The response is produced synchronously: callback already fired, the clock was NOT advanced,
      // and the delayed-fetch purgatory never held this operation.
      waitForFetchResponse(responseData)
      assertEquals(0, fetchPurgatory.watched(),
        "Supplemented consolidating fetch must NOT be parked in the delayed-fetch purgatory")
      assertEquals(1, responseData.size)
      val result = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, result.error)
      assertEquals(500L, result.highWatermark)
      assertTrue(result.records.sizeInBytes > RECORDS.sizeInBytes,
        s"Expected merged local+diskless records, got ${result.records.sizeInBytes}")
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // When local log has data below minBytes but no diskless data is available past logEndOffset,
  // the fetch must park in the purgatory and only complete after maxWaitMs elapses.
  @Test
  def testFetchConsolidatingParksUntilMaxWaitWhenNoDisklessSupplementData(): Unit = {
    // Diskless supplement returns an empty response: no data available past the local boundary yet.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        100L, 0L,
        MemoryRecords.EMPTY,
        Optional.empty(), OptionalLong.of(100L), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    var localFileRecords: FileRecords = null
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      // Stub a partition whose local log ends at 100 and exposes a matching offset snapshot, so the
      // parked DelayedFetch.tryComplete can evaluate the partition's high watermark without NPE.
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // Local read reaches the LEO (batch ends at offset 100), so the supplement fires —
      // but the supplement returns no data, so minBytes stays unmet and the fetch parks.
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val maxWaitMs = 30000L
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        maxWaitMs,
        RECORDS.sizeInBytes + 1, // minBytes > local-only size; supplement returns nothing
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      // Baselines: Yammer meters live in a shared registry, so assert on deltas, not absolute counts.
      val localBytesBefore = yammerMeterCount("ConsolidationLocalBytesPerSec")
      val supplementRateBefore = yammerMeterCount("ConsolidationSupplementRate")
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      // No diskless data to supplement -> minBytes unmet -> parked in the purgatory, not yet responded.
      assertEquals(1, fetchPurgatory.watched(),
        "Fetch must be parked in the delayed-fetch purgatory when the supplement yields no data")
      assertNull(responseData, "Response must not be produced until maxWaitMs elapses")
      // The synchronous read that then parks must not record any consolidation metrics: the
      // DelayedFetch re-read/re-supplement records them, so a sync mark here would double-count.
      assertEquals(localBytesBefore, yammerMeterCount("ConsolidationLocalBytesPerSec"),
        "Sync read must not record local bytes when parking")
      assertEquals(supplementRateBefore, yammerMeterCount("ConsolidationSupplementRate"),
        "Sync read must not record a supplement issue when parking")

      // Purgatory purges lazily — don't assert watched()==0 after completion.
      timer.advanceClock(maxWaitMs + 1)
      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      // DelayedFetch issued exactly one supplement on completion (not a second on top of a sync mark).
      assertEquals(supplementRateBefore + 1L, yammerMeterCount("ConsolidationSupplementRate"),
        "Supplement must be recorded exactly once (by DelayedFetch), not double-counted with the sync path")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessSupplementsFromDisklessWhenLocalLogBelowMinBytes(): Unit = {
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "supplement".getBytes())
    )
    var localFileRecords: FileRecords = null
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        500L, 0L,
        supplementRecords,
        Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 100L)

      // Return small local records (below minBytes threshold) AS FileRecords, matching what a
      // real local-log read produces. Using FileRecords here (not MemoryRecords) exercises the
      // production FileRecords->MemoryRecords conversion in the supplement merge path; a
      // MemoryRecords stub would vacuously pass while the real path throws ClassCastException.
      // The local batch ends at offset 100, so the local read reaches the LEO and the
      // supplement fires (see the exhaustion guard in buildConsolidationSupplementFetchInfos).
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        5000L,
        RECORDS.sizeInBytes + 1, // minBytes > local records size to trigger supplement
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      val result = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, result.error)
      // HW/LSO should come from the diskless supplement response
      assertEquals(500L, result.highWatermark)
      // Records should be merged: local + diskless
      assertTrue(result.records.sizeInBytes > RECORDS.sizeInBytes,
        s"Expected merged records to be larger than local-only, got ${result.records.sizeInBytes}")
      // Both local read and diskless fetch handler should have been called
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // A switch-pending partition has no committed seal, so the control plane holds no batches for it.
  // Registering a supplement would spend a find_batches round trip that can only come back empty and
  // would mark the supplement meters for a fetch that never had diskless data to merge.
  @Test
  def testFetchConsolidatingSwitchPendingRegistersNoSupplement(): Unit = {
    var localFileRecords: FileRecords = null
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // The local read reaches LEO, so only the pending state keeps the supplement from firing.
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val maxWaitMs = 30000L
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        maxWaitMs,
        RECORDS.sizeInBytes + 1024, // minBytes above the local read, so a supplement would fire
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      timer.advanceClock(maxWaitMs + 1)
      waitForFetchResponse(responseData)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // When the supplement returns data with an error, those bytes must NOT count toward minBytes
  // satisfaction — the response must park in the purgatory, not respond prematurely.
  @Test
  def testFetchConsolidatingSupplementWithErrorDoesNotInflateBytesReadable(): Unit = {
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "error-data".getBytes())
    )
    // Supplement returns records but with an error — bytes must not be counted
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.KAFKA_STORAGE_ERROR,
        500L, 0L,
        supplementRecords,
        Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), MemoryRecords.EMPTY),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        30000L,
        supplementRecords.sizeInBytes + 1, // minBytes would be satisfied if error bytes were counted
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap)

      // Error-bearing supplement bytes must NOT satisfy minBytes — request should park
      assertEquals(1, fetchPurgatory.watched(),
        "Fetch must park in purgatory when supplement has error — error bytes must not inflate bytesReadable")
      assertNull(responseData)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // ConsolidationLocalBytesPerSec must NOT be marked by the synchronous read when the request parks:
  // DelayedFetch re-reads the local log and records the local bytes there, so marking in the
  // synchronous path as well would double-count. When the request parks, the sync count must be 0.
  @Test
  def testFetchConsolidatingLocalBytesNotRecordedWhenRequestParks(): Unit = {
    // Supplement returns an error so its bytes do not satisfy minBytes -> the request parks.
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "error-data".getBytes())
    )
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(Errors.KAFKA_STORAGE_ERROR, 500L, 0L, supplementRecords,
        Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    var localFileRecords: FileRecords = null
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // Non-empty local read (below minBytes) for the consolidating partition: the buggy sync path
      // would mark these bytes before parking.
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        5000L,
        RECORDS.sizeInBytes + 1, // minBytes > local records size to trigger supplement
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      val localBytesBefore = yammerMeterCount("ConsolidationLocalBytesPerSec")
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        (_: Seq[(TopicIdPartition, FetchPartitionData)]) => {})

      assertEquals(1, fetchPurgatory.watched(), "Fetch must park (supplement error, minBytes unmet)")
      assertEquals(localBytesBefore, yammerMeterCount("ConsolidationLocalBytesPerSec"),
        "Sync read must not record local bytes when parking; DelayedFetch records them on completion")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // When a consolidating fetch is served synchronously (enough local bytes, no supplement needed),
  // ConsolidationLocalBytesPerSec is marked exactly once with the local-log bytes read.
  @Test
  def testFetchConsolidatingLocalBytesRecordedOnceOnImmediateResponse(): Unit = {
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    var localFileRecords: FileRecords = null
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 100L)

      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      val localBytes = localFileRecords.sizeInBytes.toLong
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      // minBytes satisfied by the local read alone -> respond immediately, no supplement, no parking.
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        5000L,
        1, // minBytes met by local read
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val localBytesBefore = yammerMeterCount("ConsolidationLocalBytesPerSec")
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(localBytesBefore + localBytes, yammerMeterCount("ConsolidationLocalBytesPerSec"),
        "Immediate response must record the local-log bytes exactly once")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // When the supplement fetch is interrupted, the thread's interrupted status must be preserved
  // so broker shutdown/request cancellation can proceed correctly.
  @Test
  def testFetchConsolidatingSupplementPreservesInterruptedStatus(): Unit = {
    val fetchHandlerCtorMockInitializer: MockedConstruction.MockInitializer[FetchHandler] = {
      case (mock, _) =>
        // Return a future that never completes — the test thread will be interrupted while waiting on .get()
        val neverCompleteFuture = new java.util.concurrent.CompletableFuture[java.util.Map[TopicIdPartition, FetchPartitionData]]()
        when(mock.handle(any(), any())).thenAnswer { _ =>
          // Interrupt the current thread so .get() throws InterruptedException
          Thread.currentThread().interrupt()
          neverCompleteFuture
        }
    }
    val fetchHandlerCtor = mockConstruction(classOf[FetchHandler], fetchHandlerCtorMockInitializer)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // Local read reaches the LEO (batch ends at offset 100), so the supplement fires
      // and the interrupt is raised inside the supplement fetch.
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), RECORDS_AT_SEAL),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        5000L,
        RECORDS.sizeInBytes + 1, // minBytes > local to trigger supplement
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        (_: Seq[(TopicIdPartition, FetchPartitionData)]) => {})

      // The interrupted status must be restored on the current thread.
      // fetchMessages returns synchronously (fires callback or parks) — either way the
      // interrupt flag must be set after the supplement catch re-interrupts the thread.
      assertTrue(Thread.interrupted(), "Thread interrupted status must be preserved after InterruptedException")
    } finally {
      // Clear any lingering interrupt so shutdown doesn't fail
      Thread.interrupted()
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // When the consumer's fetch offset is below localLogStartOffset (data moved to tiered storage),
  // the supplement must NOT be triggered — the read will route to RemoteLogManager and the
  // supplement data would be discarded by processRemoteFetches anyway.
  @Test
  def testFetchConsolidatingSkipsSupplementWhenOffsetInTieredStorageRange(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      // Local log: logEndOffset=500, localLogStartOffset=200 (offsets 0-199 are in tiered storage)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(500L)
      when(mockLog.highWatermark).thenReturn(500L)
      when(mockLog.localLogStartOffset).thenReturn(200L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      val endOffsetMetadata = new LogOffsetMetadata(500L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // readFromLog returns empty records (simulating the OffsetOutOfRange -> tiered path)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), MemoryRecords.EMPTY),
          Optional.empty(), 500L, 0L, 500L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      // Fetch at offset 50, which is below localLogStartOffset (200)
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        100L, // short maxWaitMs so the purgatory expires quickly
        1024, // minBytes > 0 to trigger supplement logic
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      // The diskless fetch handler must NOT have been called — supplement was skipped
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      // readFromLog is called at least once (inline), possibly again from DelayedFetch.onComplete
      verify(replicaManager, atLeastOnce()).readFromLog(any(), any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // Guards against the "sub-seal gap" silent-data-loss bug.
  //
  // Setup of a consolidating topic whose partition is in phase 1 of the classic-to-diskless switch (the
  // classic prefix isn't in remote storage yet, so this replica doesn't consolidate it):
  //   - classic-to-diskless seal  = 1000  (offsets [1000, ...) live in object storage / diskless)
  //   - local classic prefix      = [0, 1000) and spans multiple local log segments
  //   - local logEndOffset (LEO)  = 1000
  //
  // A consumer fetches at offset 480, which lands in an *earlier* local segment. LocalLog.read
  // serves from a single segment, so the local read returns only [480, 500) (a segment boundary
  // well below the seal). That is smaller than minBytes, so a diskless supplement would start at
  // lastBatch().nextOffset() == 500.
  //
  // But 500 is BELOW the seal (1000): the diskless control plane holds no batches for offsets
  // below the seal, so a FindBatch at 500 returns the first available batch — at the seal, 1000.
  // (The FetchHandler stub returns records starting at 1000 regardless of the requested offset,
  // faithfully modelling that "first batch at-or-after" control-plane behavior.)
  //
  // A supplement would stitch local [480, 500) directly onto diskless [1000, ...), silently
  // dropping the committed range [500, 1000). Phase 1 serves the classic prefix like a
  // non-consolidating topic, which never supplements, so the consumer gets the contiguous local
  // prefix and re-fetches to walk the remaining local segments.
  @Test
  def testFetchSwitchedPartitionInPhaseOneServesClassicPrefixWithoutSupplement(): Unit = {
    val seal = 1000L
    val localLeo = 1000L

    // Local single-segment read: offsets [480, 500). 20 records in one batch -> nextOffset == 500.
    val localRecordList = (0 until 20).map(i => new SimpleRecord(i.toLong, s"local-$i".getBytes())).toArray
    val localMemRecords = MemoryRecords.withRecords(
      2.toByte, 480L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, localRecordList: _*
    )
    var localFileRecords: FileRecords = null

    // Diskless serves from the seal: offsets [1000, 1005). Models the control plane returning the
    // first batch at-or-after the requested (sub-seal) offset of 500.
    val supplementRecordList = (0 until 5).map(i => new SimpleRecord(i.toLong, s"diskless-$i".getBytes())).toArray
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, seal, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, supplementRecordList: _*
    )
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        localLeo, 0L,
        supplementRecords,
        Optional.empty(), OptionalLong.of(localLeo), Optional.empty(), OptionalInt.empty(), false)
    )

    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(seal)
      when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(disklessTopicPartition.topicPartition()))
        .thenReturn(true)
      // The fetch offset (480) is on an older segment than the local LEO, so the local read returns
      // a single sub-seal segment and the supplement is skipped. minBytes stays unmet, so the fetch
      // parks; on tryComplete, DelayedFetch Case F (older segment) force-completes with the local
      // data. Stub the partition + offset snapshot so the parked tryComplete can evaluate it.
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(localLeo)
      when(mockLog.highWatermark).thenReturn(localLeo)
      when(mockPartition.log).thenReturn(Some(mockLog))
      // endOffset on a NEWER segment than the fetch offset (480, baseOffset 0) so Case F fires.
      val endOffsetMetadata = new LogOffsetMetadata(localLeo, 500L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      localFileRecords = memoryRecordsToFileRecords(localMemRecords)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(480L, 0L, 0), localFileRecords),
          Optional.empty(), localLeo, 0L, localLeo, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        1000L,
        localMemRecords.sizeInBytes + 1, // minBytes > local-only size to trigger the supplement
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 480L, 0L, 1024 * 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      val result = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, result.error)

      // The supplement must NOT have been issued: a sub-seal supplement is the bug.
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())

      // The consumer sees only the contiguous local prefix [480, 500); no diskless records spliced
      // in from the seal, so no gap. The consumer re-fetches from 500 to walk the rest of the log.
      val offsets = result.records.records().asScala.map(_.offset()).toList
      val gaps = offsets.sliding(2).collect { case Seq(a, b) if b != a + 1 => (a, b) }.toList
      assertTrue(gaps.isEmpty,
        s"Consumer-visible records must be contiguous, but found offset gap(s): $gaps. " +
          s"A supplement started below the seal $seal would make diskless serve from the seal, " +
          s"silently skipping the committed range. Offsets=$offsets")
      assertTrue(offsets.nonEmpty && offsets.last < seal,
        s"Expected only sub-seal local records, got offsets=$offsets")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // Mixed fetch: consolidating (local below minBytes) + pure-diskless + classic in one request.
  // The consolidating partition gets a synchronous supplement; the pure-diskless partition goes
  // through the normal delayed path; the classic partition is served from the local log.
  // fetchDisklessMessages is called twice — once for the supplement, once for the delayed diskless fetch.
  @Test
  def testFetchMixedConsolidatingPureDisklessAndClassicPartitions(): Unit = {
    val pureDisklessTp = new TopicIdPartition(Uuid.randomUuid(), 0, "pure-diskless")
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "supplement".getBytes())
    )
    val disklessRecords = MemoryRecords.withRecords(
      2.toByte, 200L, Compression.NONE, TimestampType.CREATE_TIME, 789L, 0.toShort, 0, 0, false, new SimpleRecord(0, "diskless".getBytes())
    )
    // First call: supplement for consolidating partition. Second call: delayed fetch for pure-diskless.
    val fetchHandlerCtorMockInitializer: MockedConstruction.MockInitializer[FetchHandler] = {
      case (mock, _) =>
        when(mock.handle(any(), any()))
          .thenReturn(CompletableFuture.completedFuture(
            Map(disklessTopicPartition -> new FetchPartitionData(
              Errors.NONE, 500L, 0L, supplementRecords,
              Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)
            ).asJava))
          .thenReturn(CompletableFuture.completedFuture(
            Map(pureDisklessTp -> new FetchPartitionData(
              Errors.NONE, 300L, 0L, disklessRecords,
              Optional.empty(), OptionalLong.of(300L), Optional.empty(), OptionalInt.empty(), false)
            ).asJava))
    }
    val fetchHandlerCtor = mockConstruction(classOf[FetchHandler], fetchHandlerCtorMockInitializer)

    // findBatches is needed for DelayedFetch.tryComplete to fire for the pure-diskless partition.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(pureDisklessTp)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(300L)
    when(findBatchResponse.estimatedByteSize(200L)).thenReturn(disklessRecords.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic(), pureDisklessTp.topic()),
      controlPlane = Some(cp),
      topicIdMapping = Map(pureDisklessTp.topic() -> pureDisklessTp.topicId()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    var localFileRecords: FileRecords = null
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      val consolidatingPartition = mock(classOf[Partition])
      val consolidatingLog = mock(classOf[UnifiedLog])
      when(consolidatingLog.logEndOffset).thenReturn(100L)
      when(consolidatingLog.highWatermark).thenReturn(100L)
      when(consolidatingPartition.log).thenReturn(Some(consolidatingLog))
      val consolidatingEndOffset = new LogOffsetMetadata(100L, 0L, 0)
      when(consolidatingPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, consolidatingEndOffset, consolidatingEndOffset, consolidatingEndOffset))
      doReturn(Right(consolidatingPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(consolidatingPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // Consolidating local read reaches the LEO (batch ends at offset 100), so the
      // supplement fires.
      localFileRecords = memoryRecordsToFileRecords(RECORDS_AT_SEAL)
      doReturn(Seq(
        disklessTopicPartition -> new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(99L, 0L, 0), localFileRecords),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ),
        classicTopicPartition -> new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        )
      )).when(replicaManager).readFromLog(any(), any(), any(), any())

      val classicPartition = mock(classOf[Partition])
      val classicEndOffset = new LogOffsetMetadata(10L, 0L, RECORDS.sizeInBytes())
      when(classicPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, classicEndOffset, classicEndOffset, classicEndOffset))
      doReturn(classicPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(classicTopicPartition.topicPartition()))

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        5000L,
        RECORDS.sizeInBytes + 1,
        1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty()),
        pureDisklessTp -> new PartitionData(pureDisklessTp.topicId(), 200L, 0L, 1024, Optional.empty()),
        classicTopicPartition -> new PartitionData(classicTopicPartition.topicId(), 1L, 0L, 1024, Optional.empty()),
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(3, responseData.size)

      // Consolidating partition: merged local + supplement, HW from diskless
      val consolidatingResult = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, consolidatingResult.error)
      assertEquals(500L, consolidatingResult.highWatermark)
      assertTrue(consolidatingResult.records.sizeInBytes > RECORDS.sizeInBytes,
        "Consolidating partition must have merged local+diskless records")

      // Pure-diskless partition: served from diskless handler via delayed path
      val disklessResult = responseData(pureDisklessTp)
      assertEquals(Errors.NONE, disklessResult.error)
      assertEquals(300L, disklessResult.highWatermark)

      // Classic partition: served from local log
      val classicResult = responseData(classicTopicPartition)
      assertEquals(Errors.NONE, classicResult.error)
      assertEquals(10L, classicResult.highWatermark)
      assertEquals(RECORDS, classicResult.records)

      // Two diskless handler calls: one for the supplement, one for the delayed diskless fetch
      verify(fetchHandlerCtor.constructed().get(0), times(2)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // --- buildConsolidationSupplementFetchInfos unit tests ---

  private def singleRecordAt(offset: Long): MemoryRecords =
    MemoryRecords.withRecords(
      2.toByte, offset, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "local".getBytes())
    )

  private def logReadResult(
      records: MemoryRecords,
      fetchOffset: Long = 50L,
      preferredReadReplica: OptionalInt = OptionalInt.empty()
  ): LogReadResult =
    new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(fetchOffset, 0L, 0), records),
      Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), preferredReadReplica, Errors.NONE
    )

  /**
   * Supplement requests must follow fetchInfos, not the iteration order of the `supplements` HashMap, because
   * fetchDisklessMessages requires the rotated order (see its javadoc).
   *
   * Eight partitions: enough that the HashMap order differs from insertion order.
   */
  @Test
  def testBuildConsolidationSupplementFetchInfosFollowsFetchInfoOrder(): Unit = {
    val topicId = Uuid.randomUuid()
    val partitions = (0 until 8).map(p => new TopicIdPartition(topicId, p, "diskless"))
    // Each local read ends at offset 51, which is the log end offset, so every partition takes a supplement.
    val logEndOffset = 51L
    val supplements = mutable.HashMap(partitions.map(_ -> logEndOffset): _*)
    val fetchInfos = partitions.map(tp => tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    partitions.foreach { tp =>
      logReadResultMap.put(tp, logReadResult(singleRecordAt(50L)))
    }

    val replicaManager = createReplicaManager(List("diskless"))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertEquals(partitions, result.map(_._1),
        "supplement requests must stay in fetch-session order; find_batches allocates the shared budget in this order")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // An empty local read with no error (for example when an earlier partition used up the request
  // byte budget) gives the supplement nothing to continue. A supplement at the log end offset would
  // make the consumer skip [fetchOffset, logEndOffset).
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsEmptyLocalReadBelowLogEndOffset(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 100L)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, logReadResult(MemoryRecords.EMPTY, fetchOffset = 50L))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement for an empty local read below the log end offset, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsPartitionWithoutLocalReadResultBelowLogEndOffset(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 100L)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, new util.HashMap[TopicIdPartition, LogReadResult]())
      assertTrue(result.isEmpty, s"Expected no supplement without a local read result, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Routing admits only fetches below the log end offset, but the builder doesn't rely on that: an
  // empty read gets no supplement even when it starts at the log end offset.
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsEmptyLocalReadAtLogEndOffset(): Unit = {
    val tp = disklessTopicPartition
    val logEndOffset = 100L
    val supplements = mutable.HashMap(tp -> logEndOffset)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), logEndOffset, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, logReadResult(MemoryRecords.EMPTY, fetchOffset = logEndOffset))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement for an empty local read at the log end offset, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // DelayedFetch re-reads on completion, and the re-read can return a preferred read replica.
  // The consumer then switches replicas, so a diskless supplement must not be appended.
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsPartitionWithPreferredReadReplica(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 51L)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, logReadResult(singleRecordAt(50L), preferredReadReplica = OptionalInt.of(2)))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement for a preferred read replica, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The re-read in DelayedFetch can come back as a remote storage redirect when local retention
  // moved the log start offset past fetchOffset. The remote read serves that range instead.
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsPartitionWithRemoteStorageFetch(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 100L)
    val partitionData = new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty())
    val fetchInfos = Seq(tp -> partitionData)
    val remoteFetch = new RemoteStorageFetchInfo(1024, false, tp, partitionData, FetchIsolation.HIGH_WATERMARK)
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), MemoryRecords.EMPTY, false, Optional.empty(), Optional.of(remoteFetch)),
      Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement for a remote storage redirect, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosDeductsLocalBytesFromBudget(): Unit = {
    val tp = disklessTopicPartition
    // Single record at offset 50 → nextOffset 51. Seal at 51 so the local read reaches the LEO
    // and the supplement is emitted (see the exhaustion guard).
    val supplements = mutable.HashMap(tp -> 51L)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 50L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "local".getBytes())
    )
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), localRecords),
      Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertEquals(1, result.size)
      val (_, partitionData) = result.head
      assertEquals(1024 - localRecords.sizeInBytes, partitionData.maxBytes)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsWhenLocalReadEndsMidBatch(): Unit = {
    val tp = disklessTopicPartition
    // The local log grew past the log end offset captured at routing (20), so the last complete
    // batch ends at 20 and passes the exhaustion guard. The byte budget cut the read inside the
    // next batch, so the records end with a partial batch.
    val supplements = mutable.HashMap(tp -> 20L)
    def batch(baseOffset: Long) = MemoryRecords.withRecords(
      2.toByte, baseOffset, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false,
      (0 until 10).map(i => new SimpleRecord(i, ("v" + i).getBytes())): _*)
    val full = ByteBuffer.allocate(batch(0).sizeInBytes * 3)
    Seq(0L, 10L, 20L).foreach(o => full.put(batch(o).buffer()))
    full.flip()
    val truncated = full.slice()
    truncated.limit(truncated.limit() - 5)
    val localRecords = MemoryRecords.readableRecords(truncated)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 0L, 0L, 1024 * 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(0L, 0L, 0), localRecords),
      Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement after a partial tail batch, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsWhenFileRecordsEndsMidBatch(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 20L)
    def batch(baseOffset: Long) = MemoryRecords.withRecords(
      2.toByte, baseOffset, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false,
      (0 until 10).map(i => new SimpleRecord(i, ("v" + i).getBytes())): _*)
    val full = ByteBuffer.allocate(batch(0).sizeInBytes * 3)
    Seq(0L, 10L, 20L).foreach(o => full.put(batch(o).buffer()))
    full.flip()
    val fullRecords = MemoryRecords.readableRecords(full)
    val twoBatchBytes = batch(0).sizeInBytes * 2
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 0L, 0L, 1024 * 1024, Optional.empty()))

    val replicaManager = createReplicaManager(List(tp.topic()))
    var fileRecords: FileRecords = null
    try {
      fileRecords = memoryRecordsToFileRecords(fullRecords)
      // Check both a cut inside the batch body and a cut inside the batch header (fewer than 17 bytes).
      for (sliceSize <- Seq(fileRecords.sizeInBytes - 5, twoBatchBytes + 8)) {
        val slice = fileRecords.slice(0, sliceSize)
        val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
        logReadResultMap.put(tp, new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(0L, 0L, 0), slice),
          Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
        val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
        assertTrue(result.isEmpty, s"Expected no supplement for FileRecords slice of $sliceSize bytes, got $result")
      }
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      if (fileRecords != null) fileRecords.close()
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsScanWhenIneligibleAndScansOnceWhenEligible(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 51L)
    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      // Budget exhausted: remainingBytes == 0 must skip scanning batches.
      val budgetExhaustedRecords = spy(singleRecordAt(50L))
      val exhaustedInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, budgetExhaustedRecords.sizeInBytes, Optional.empty()))
      val exhaustedMap = new util.HashMap[TopicIdPartition, LogReadResult]()
      exhaustedMap.put(tp, logReadResult(budgetExhaustedRecords))
      assertTrue(replicaManager.buildConsolidationSupplementFetchInfos(supplements, exhaustedInfos, exhaustedMap).isEmpty)
      verify(budgetExhaustedRecords, never()).batches()

      // Unusable local read: preferred read replica must skip scanning batches.
      val redirectedRecords = spy(singleRecordAt(50L))
      val eligibleInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
      val redirectedMap = new util.HashMap[TopicIdPartition, LogReadResult]()
      redirectedMap.put(tp, logReadResult(redirectedRecords, preferredReadReplica = OptionalInt.of(2)))
      assertTrue(replicaManager.buildConsolidationSupplementFetchInfos(supplements, eligibleInfos, redirectedMap).isEmpty)
      verify(redirectedRecords, never()).batches()

      // Eligible read: must walk batches once.
      val eligibleRecords = spy(singleRecordAt(50L))
      val eligibleMap = new util.HashMap[TopicIdPartition, LogReadResult]()
      eligibleMap.put(tp, logReadResult(eligibleRecords))
      assertEquals(1, replicaManager.buildConsolidationSupplementFetchInfos(supplements, eligibleInfos, eligibleMap).size)
      verify(eligibleRecords, times(1)).batches()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosDropsPartitionWhenBudgetExhausted(): Unit = {
    val tp = disklessTopicPartition
    val supplements = mutable.HashMap(tp -> 100L)
    // Local read already consumed the full budget
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 50L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "x".getBytes())
    )
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, localRecords.sizeInBytes, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), localRecords),
      Optional.empty(), 0L, 0L, 0L, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty, s"Expected no supplement when local bytes >= maxBytes, got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testBuildConsolidationSupplementFetchInfosIgnoresPartitionsNotInFetchInfos(): Unit = {
    val tp = disklessTopicPartition
    val otherTp = new TopicIdPartition(Uuid.randomUuid(), 0, "other")
    val supplements = mutable.HashMap(tp -> 51L, otherTp -> 200L)
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 50L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, logReadResult(singleRecordAt(50L)))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertEquals(1, result.size)
      assertEquals(tp, result.head._1)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // When the local read stops at a segment boundary BELOW the local log end offset (the seal),
  // no supplement must be emitted. The diskless range starts at the seal, so supplementing from
  // an offset below it would stitch the local prefix directly onto the diskless range and silently
  // drop the committed range [supplementStartOffset, seal). The consumer instead re-fetches and
  // walks the remaining local segments, as it would for any classic multi-segment lag.
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsWhenLocalReadBelowSeal(): Unit = {
    val tp = disklessTopicPartition
    val logEndOffset = 5000L
    val supplements = mutable.HashMap(tp -> logEndOffset)
    // Local records end at offset 1999 (batch with baseOffset=1995, 5 records → lastOffset=1999,
    // nextOffset=2000), well below the seal at 5000.
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 1995L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false,
      new SimpleRecord(0, "a".getBytes()), new SimpleRecord(0, "b".getBytes()),
      new SimpleRecord(0, "c".getBytes()), new SimpleRecord(0, "d".getBytes()),
      new SimpleRecord(0, "e".getBytes())
    )
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 1995L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(1995L, 0L, 0), localRecords),
      Optional.empty(), 0L, 0L, logEndOffset, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty,
        s"Expected no supplement when the local read (nextOffset 2000) is below the seal ($logEndOffset), got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Same sub-seal scenario but with FileRecords from an older segment (matching production reads).
  // No supplement must be emitted while the local read is below the seal.
  @Test
  def testBuildConsolidationSupplementFetchInfosSkipsWhenFileRecordsBelowSeal(): Unit = {
    val tp = disklessTopicPartition
    val logEndOffset = 5000L
    val supplements = mutable.HashMap(tp -> logEndOffset)
    // Simulate a read from segment 0 that ends at offset 1999 — as FileRecords, matching production
    val localMemRecords = MemoryRecords.withRecords(
      2.toByte, 1995L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false,
      new SimpleRecord(0, "seg0-a".getBytes()), new SimpleRecord(0, "seg0-b".getBytes()),
      new SimpleRecord(0, "seg0-c".getBytes()), new SimpleRecord(0, "seg0-d".getBytes()),
      new SimpleRecord(0, "seg0-e".getBytes())
    )
    var localFileRecords: FileRecords = null
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 1995L, 0L, 1024 * 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      localFileRecords = memoryRecordsToFileRecords(localMemRecords)
      logReadResultMap.put(tp, new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(1995L, 0L, 0), localFileRecords),
        Optional.empty(), 0L, 0L, logEndOffset, 0L, 0L, OptionalLong.empty(), Errors.NONE
      ))

      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertTrue(result.isEmpty,
        s"Expected no supplement when the FileRecords read (nextOffset 2000) is below the seal ($logEndOffset), got $result")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  // When the local read reaches the local log end offset (the seal), the supplement is emitted
  // starting at the seal — the boundary-spanning case the supplement exists for.
  @Test
  def testBuildConsolidationSupplementFetchInfosEmittedWhenLocalReadReachesSeal(): Unit = {
    val tp = disklessTopicPartition
    val seal = 2000L
    val supplements = mutable.HashMap(tp -> seal)
    // Local records end exactly at the seal (baseOffset=1995, 5 records → nextOffset=2000).
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 1995L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false,
      new SimpleRecord(0, "a".getBytes()), new SimpleRecord(0, "b".getBytes()),
      new SimpleRecord(0, "c".getBytes()), new SimpleRecord(0, "d".getBytes()),
      new SimpleRecord(0, "e".getBytes())
    )
    val fetchInfos = Seq(tp -> new PartitionData(tp.topicId(), 1995L, 0L, 1024, Optional.empty()))
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]()
    logReadResultMap.put(tp, new LogReadResult(
      new FetchDataInfo(new LogOffsetMetadata(1995L, 0L, 0), localRecords),
      Optional.empty(), 0L, 0L, seal, 0L, 0L, OptionalLong.empty(), Errors.NONE
    ))

    val replicaManager = createReplicaManager(List(tp.topic()))
    try {
      val result = replicaManager.buildConsolidationSupplementFetchInfos(supplements, fetchInfos, logReadResultMap)
      assertEquals(1, result.size)
      val (_, partitionData) = result.head
      // Supplement starts at the seal (== local nextOffset), contiguous with the local read.
      assertEquals(seal, partitionData.fetchOffset,
        "Supplement must start at the seal once the local read reaches the local log end offset")
      assertEquals(1024 - localRecords.sizeInBytes, partitionData.maxBytes)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // --- mergeConsolidationSupplement unit tests ---

  @Test
  def testMergeConsolidationSupplementCombinesMemoryRecords(): Unit = {
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 0L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "local".getBytes())
    )
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "supplement".getBytes())
    )
    val localData = new FetchPartitionData(Errors.NONE, 100L, 0L, localRecords,
      Optional.empty(), OptionalLong.of(80L), Optional.empty(), OptionalInt.empty(), false)
    val supplementData = new FetchPartitionData(Errors.NONE, 500L, 0L, supplementRecords,
      Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)

    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val result = replicaManager.mergeConsolidationSupplement(disklessTopicPartition, localData, supplementData)
      assertEquals(Errors.NONE, result.error)
      assertEquals(500L, result.highWatermark)
      assertEquals(OptionalLong.of(500L), result.lastStableOffset)
      assertTrue(result.records.sizeInBytes > localRecords.sizeInBytes,
        "Merged records must be larger than local-only")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testMergeConsolidationSupplementMaterializesFileRecords(): Unit = {
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 0L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "local".getBytes())
    )
    val localFileRecords = memoryRecordsToFileRecords(localRecords)
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "supplement".getBytes())
    )
    val localData = new FetchPartitionData(Errors.NONE, 100L, 0L, localFileRecords,
      Optional.empty(), OptionalLong.of(80L), Optional.empty(), OptionalInt.empty(), false)
    val supplementData = new FetchPartitionData(Errors.NONE, 500L, 0L, supplementRecords,
      Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)

    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val result = replicaManager.mergeConsolidationSupplement(disklessTopicPartition, localData, supplementData)
      assertEquals(500L, result.highWatermark)
      assertTrue(result.records.sizeInBytes > 0)
      // Must not throw ClassCastException: FileRecords must have been converted before ConcatenatedRecords
      assertInstanceOf(classOf[ConcatenatedRecords], result.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      if (localFileRecords != null) localFileRecords.close()
    }
  }

  @Test
  def testMergeConsolidationSupplementReturnsLocalDataOnUnknownLocalRecordsType(): Unit = {
    val localData = new FetchPartitionData(Errors.NONE, 100L, 0L, mock(classOf[org.apache.kafka.common.record.internal.Records]),
      Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    val supplementRecords = MemoryRecords.withRecords(
      2.toByte, 100L, Compression.NONE, TimestampType.CREATE_TIME, 456L, 0.toShort, 0, 0, false, new SimpleRecord(0, "s".getBytes())
    )
    val supplementData = new FetchPartitionData(Errors.NONE, 500L, 0L, supplementRecords,
      Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)

    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val result = replicaManager.mergeConsolidationSupplement(disklessTopicPartition, localData, supplementData)
      assertSame(localData, result)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testMergeConsolidationSupplementReturnsLocalDataOnUnknownSupplementRecordsType(): Unit = {
    val localRecords = MemoryRecords.withRecords(
      2.toByte, 0L, Compression.NONE, TimestampType.CREATE_TIME, 123L, 0.toShort, 0, 0, false, new SimpleRecord(0, "local".getBytes())
    )
    val localData = new FetchPartitionData(Errors.NONE, 100L, 0L, localRecords,
      Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    val supplementData = new FetchPartitionData(Errors.NONE, 500L, 0L, mock(classOf[org.apache.kafka.common.record.internal.Records]),
      Optional.empty(), OptionalLong.of(500L), Optional.empty(), OptionalInt.empty(), false)

    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
    try {
      val result = replicaManager.mergeConsolidationSupplement(disklessTopicPartition, localData, supplementData)
      assertSame(localData, result)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchConsolidatingDisklessPartitionOfflineReturnsKafkaStorageError(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(250L)
    when(findBatchResponse.estimatedByteSize(120L)).thenReturn(0)
    when(findBatchResponse.errors()).thenReturn(Errors.OFFSET_OUT_OF_RANGE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionAsError(replicaManager, Errors.KAFKA_STORAGE_ERROR)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.KAFKA_STORAGE_ERROR, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessPartitionMissingReplicaReturnsNotLeaderOrFollower(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionAsError(replicaManager, Errors.NOT_LEADER_OR_FOLLOWER)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessUnknownPartitionReturnsUnknownTopicOrPartition(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionAsError(replicaManager, Errors.UNKNOWN_TOPIC_OR_PARTITION)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => responseData = response.toMap
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessErrorAppendedWhenOtherPartitionReadsFromUnifiedLog(): Unit = {
    val disklessTopicPartition2 = new TopicIdPartition(Uuid.randomUuid(), 0, "diskless2")
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic(), disklessTopicPartition2.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic(), disklessTopicPartition2.topic()),
      topicIdMapping = Map(disklessTopicPartition2.topic() -> disklessTopicPartition2.topicId()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition2.topicPartition()))
        .thenReturn(100L)

      doReturn(Left(Errors.KAFKA_STORAGE_ERROR)).when(replicaManager).getPartitionOrError(
        ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      stubConsolidatingPartitionWithLocalLeoFor(replicaManager, disklessTopicPartition2, localLeo = 200L,
        localLogStartOffset = 100L)

      doReturn(Seq(disklessTopicPartition2 ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty()),
        disklessTopicPartition2 -> new PartitionData(disklessTopicPartition2.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(2, responseData.size)
      assertEquals(Errors.KAFKA_STORAGE_ERROR, responseData(disklessTopicPartition).error)
      assertEquals(MemoryRecords.EMPTY, responseData(disklessTopicPartition).records)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition2).error)
      assertEquals(RECORDS, responseData(disklessTopicPartition2).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessAboveClassicStartButBelowLocalLeoReadsFromUnifiedLog(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(50L)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 200L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 75L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessAtOrAboveLocalLeoUsesDisklessPath(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(110L)
    when(findBatchResponse.estimatedByteSize(100L)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 100L)

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 100L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessBelowLocalLeoButAtHighWatermarkUsesDisklessPath(): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 0L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLocalLeo(
        replicaManager, localLeo = 100L, localHighWatermark = Some(50L))

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val hwLagFetchesBefore = yammerMeterCount("ConsolidationHighWatermarkLagFetchRate")
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(1)).handle(any(), any())
      // The local log holds offset 50 (LEO is 100) but the high watermark does not, so this fetch is
      // the window the meter exists to make visible.
      assertEquals(hwLagFetchesBefore + 1L, yammerMeterCount("ConsolidationHighWatermarkLagFetchRate"),
        "A consumer read routed to Inkless while the local log holds the offset must be recorded")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingFollowerBelowLeoAtHighWatermarkReadsFromUnifiedLog(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      // Never switched, so the seal floor cannot decide the routing: only the follower's LEO
      // frontier keeps this read on the local log.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLocalLeo(
        replicaManager, localLeo = 100L, localHighWatermark = Some(50L))
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), RECORDS),
          Optional.empty(), 50L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        1, -1L,
        0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val localBytesBefore = yammerMeterCount("ConsolidationLocalBytesPerSec")
      val hwLagFetchesBefore = yammerMeterCount("ConsolidationHighWatermarkLagFetchRate")
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      // Replication traffic is not a consumer consolidation local read: a follower never receives a
      // supplement, so its bytes must stay out of the consolidation meter.
      assertEquals(localBytesBefore, yammerMeterCount("ConsolidationLocalBytesPerSec"),
        "Follower replication bytes must not be recorded as consolidation local bytes")
      assertEquals(hwLagFetchesBefore, yammerMeterCount("ConsolidationHighWatermarkLagFetchRate"),
        "A follower reads to LEO, so it is never in the high-watermark-lag window")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // The diskless pruner deletes batches up to highestOffsetInRemoteStorage, so
  // [logStartOffset, localLogStartOffset) exists only in the remote tier. A high watermark
  // restored below that range (missing or stale checkpoint) must not route those offsets to
  // diskless, which answers OFFSET_OUT_OF_RANGE for them: the local read has to run so it can
  // throw OffsetOutOfRangeException and reach RemoteLogManager.
  @Test
  def testFetchConsolidatingTieredRangeAboveHighWatermarkReadsFromUnifiedLog(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLogStart(
        replicaManager, disklessTopicPartition, localLeo = 500L, isLeader = true,
        localLogStartOffset = 200L, localHighWatermark = Some(0L))
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), RECORDS),
          Optional.empty(), 0L, 0L, 500L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // Diskless never held [0, classicToDisklessStartOffset), so a consumer fetching the classic prefix
  // of a switched partition must stay on the unified log read path, which serves it from remote
  // storage, even when this replica's high watermark has not caught up: routing it to diskless
  // would answer OFFSET_OUT_OF_RANGE for records the log holds. The response is empty until the
  // high watermark advances, and DelayedFetch returns it
  // immediately (case F, fetch offset beyond the isolation bound), so the consumer re-fetches rather
  // than waiting out fetch.max.wait.ms. The supplement must stay off: a read stopped at the high
  // watermark is no proof that the local log is exhausted.
  @Test
  def testFetchConsolidatingBelowSealAboveHighWatermarkStaysLocalWithoutSupplement(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(100L)
      when(mockLog.highWatermark).thenReturn(50L)
      when(mockLog.localLogStartOffset).thenReturn(100L)
      when(mockPartition.log).thenReturn(Some(mockLog))
      when(mockPartition.isLeader).thenReturn(true)
      val hwMetadata = new LogOffsetMetadata(50L, 0L, 0)
      val endOffsetMetadata = new LogOffsetMetadata(100L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, hwMetadata, hwMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      // A HIGH_WATERMARK read at an offset above the high watermark returns no records.
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(60L, 0L, 0), MemoryRecords.EMPTY),
          Optional.empty(), 50L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        30000L, 1024, 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 60L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val hwLagFetchesBefore = yammerMeterCount("ConsolidationHighWatermarkLagFetchRate")
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error)
      assertEquals(0, responseData(disklessTopicPartition).records.sizeInBytes,
        "A below-seal read above the high watermark has nothing committed to return yet")
      verify(replicaManager, atLeastOnce()).readFromLog(any(), any(), any(), any())
      // Diskless holds nothing below the seal, so neither the read nor a supplement may go there.
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      assertEquals(hwLagFetchesBefore, yammerMeterCount("ConsolidationHighWatermarkLagFetchRate"),
        "A fetch served from the local log must not count as routed to Inkless")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // A switch-pending partition serves every offset from the local log, so a fetch above its high
  // watermark is not routed to Inkless and must not be counted as if it were.
  @Test
  def testFetchConsolidatingSwitchPendingDoesNotCountAsHighWatermarkLagRouted(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      stubConsolidatingPartitionWithLocalLeo(
        replicaManager, localLeo = 100L, localHighWatermark = Some(50L))
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(60L, 0L, 0), MemoryRecords.EMPTY),
          Optional.empty(), 50L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 60L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val hwLagFetchesBefore = yammerMeterCount("ConsolidationHighWatermarkLagFetchRate")
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      verify(replicaManager, atLeastOnce()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      assertEquals(hwLagFetchesBefore, yammerMeterCount("ConsolidationHighWatermarkLagFetchRate"),
        "A switch-pending fetch is served locally, so it must not count as routed to Inkless")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // Without a local log, diskless holds only the offsets from the seal. A consumer fetch below the seal
  // must retry, because the control plane gives the batch at the seal before the first prune.
  @ParameterizedTest
  @CsvSource(Array(
    "-1, 50, OFFSET_NOT_AVAILABLE, false",
    "-1, 100, NONE, true",
    "2, 50, NONE, false"))
  def testFetchConsolidatingWithNoLocalLogDefersConsumerFetchBelowSeal(replicaId: Int,
                                                                        fetchOffset: Long,
                                                                        expectedError: Errors,
                                                                        readsDiskless: Boolean): Unit = {
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        110L, 100L,
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor = mockFetchHandler(disklessResponse)
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(110L)
    when(findBatchResponse.estimatedByteSize(50L)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithoutLocalLog(replicaManager)

      val fetchParams = new FetchParams(
        replicaId, -1L,
        0L, 1, 1024,
        if (replicaId >= 0) FetchIsolation.LOG_END else FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      val deferredBefore = yammerMeterCount("ConsolidationDeferredPrefixFetchRate")
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(expectedError, responseData(disklessTopicPartition).error)
      verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), times(if (readsDiskless) 1 else 0)).handle(any(), any())
      val deferred = if (expectedError == Errors.OFFSET_NOT_AVAILABLE) 1L else 0L
      assertEquals(deferredBefore + deferred, yammerMeterCount("ConsolidationDeferredPrefixFetchRate"))
      if (replicaId >= 0) {
        assertEquals(100L, responseData(disklessTopicPartition).highWatermark)
        assertEquals(0, responseData(disklessTopicPartition).records.sizeInBytes)
      }
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // The offset is deleted, so the consumer must reset. A retry does not help.
  @Test
  def testFetchConsolidatingWithNoLocalLogBelowCrossTierEarliestStaysOutOfRange(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(java.lang.Long.valueOf(30L))
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      crossTierLogStartCache = Some(cache),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithoutLocalLog(replicaManager)

      val fetchParams = new FetchParams(-1, -1L, 0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 10L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val deferredBefore = yammerMeterCount("ConsolidationDeferredPrefixFetchRate")
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, responseData(disklessTopicPartition).error)
      assertEquals(deferredBefore, yammerMeterCount("ConsolidationDeferredPrefixFetchRate"))
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingMetadataButConsolidationDisabledUsesClassicStartOffsetRule(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFetchConsolidatingDisklessSwitchPendingReadsFromUnifiedLogWhenConsolidationEnabled(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      // Ensure we don't generate an additional invalid response from the consolidating-partition check.
      stubConsolidatingPartitionWithoutLocalLog(replicaManager)

      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      waitForFetchResponse(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFindBatches(): Unit = {
    // Given
    val disklessTopicPartition2 = new TopicIdPartition(Uuid.randomUuid(), 0, "diskless2")
    val fetchOffset = 15L  // fetch offset below the high watermark
    val hwm = fetchOffset + 10L

    // Prepare the FindBatchResponse to be returned by the ControlPlane for the requests that will be executed
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse, findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(
      disklessTopicPartition -> new FetchPartitionData(
        Errors.NONE, hwm, 0L, RECORDS, Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false
      ),
      disklessTopicPartition2 -> new FetchPartitionData(
        Errors.NONE, hwm, 0L, RECORDS, Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false
      )
    )
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)
    val replicaManager = try {
      createReplicaManager(
        List(disklessTopicPartition.topic(), disklessTopicPartition2.topic()),
        controlPlane = Some(cp),
        topicIdMapping = Map(disklessTopicPartition2.topic() -> disklessTopicPartition2.topicId())
      )
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // When we try to fetch messages from the diskless topic partitions with a consumer fetch, with a request that
    // does not specify the topic id
    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      100, 100, 100, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty()),
      // fetch from diskless2 without specifying the topic id
      new TopicIdPartition(Uuid.ZERO_UUID, disklessTopicPartition2.topicPartition()) -> new PartitionData(Uuid.ZERO_UUID, fetchOffset, 0L, 123, Optional.empty()),
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
    }
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

    // Response also includes records from the topic without topic id. The response preserves the
    // client's original zero-UUID partition key for diskless2 (topic id is only resolved
    // internally for the diskless read), so the fetch session can match the response back to the
    // request that omitted the topic id (KC-353).
    val expectedResponse = disklessResponse.map {
      case (tp, data) if tp == disklessTopicPartition2 =>
        new TopicIdPartition(Uuid.ZERO_UUID, tp.topicPartition()) -> data
      case other => other
    }
    assertNotNull(responseData)
    assertEquals(2, responseData.size)
    assertEquals(expectedResponse, responseData)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessSatisfiesMinBytes(): Unit = {
    // Given
    val minBytes = RECORDS.sizeInBytes()  // Same as the size of the records to ensure it satisfies minBytes
    val fetchOffset = 15L  // fetch offset below the high watermark
    val hwm = fetchOffset + 10L
    val maxWaitMs = 10L
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        hwm, 0L,  // log offset range
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // When we try to fetch messages from the diskless topic partition with a consumer fetch
    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty())
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
    }
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    // Then we should get a response with the diskless topic partition data,
    // as tryComplete can fulfill the minBytes requirement and force complete the delayed fetch.
    assertNotNull(responseData)
    assertEquals(1, responseData.size)
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessAndClassicSatisfiesMinBytes(): Unit = {
    // Given
    val minBytes = RECORDS.sizeInBytes() * 2  // Same as the size of the records from both topic types to ensure it satisfies minBytes
    val fetchOffset = 15L  // fetch offset below the high watermark
    val hwm = fetchOffset + 10L
    val maxWaitMs = 10L
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(RECORDS.sizeInBytes()) // first half of the bytes available from diskless
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        hwm, 0L,  // log offset range
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      // spy to inject readFromLog mock
      spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp)))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // Prepare the classic topic partition response
    doReturn(Seq(classicTopicPartition ->
      new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
        Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
      ))
    ).when(replicaManager).readFromLog(any(), any(), any(), any())
    val partition = mock(classOf[Partition])
    val endOffset = new LogOffsetMetadata(11L, 0L, RECORDS.sizeInBytes())  // next half of bytes available from classic
    val offsetSnapshot = new LogOffsetSnapshot(0L, endOffset, endOffset, endOffset)
    when(partition.fetchOffsetSnapshot(any(), any())).thenReturn(offsetSnapshot)
    doReturn(partition)
      .when(replicaManager).getPartitionOrException(classicTopicPartition.topicPartition())

    // When we try to fetch messages from both topic types partitions with a consumer fetch
    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty()),
      classicTopicPartition -> new PartitionData(classicTopicPartition.topicId(), 1L, 0L, 123, Optional.empty()),
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
    }
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    // Then we should get a response with the both topic types data
    assertNotNull(responseData)
    assertEquals(2, responseData.size)
    // diskless topic partition data
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    // classic topic partition data
    val classicPartitionResponse = responseData(classicTopicPartition)
    assertEquals(Errors.NONE, classicPartitionResponse.error)
    assertEquals(0L, classicPartitionResponse.logStartOffset)
    assertEquals(10L, classicPartitionResponse.highWatermark)
    assertEquals(RECORDS, classicPartitionResponse.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessAndClassicSatisfiesMinBytesJustWithClassicRecords(): Unit = {
    // Given
    val minBytes = RECORDS.sizeInBytes()  // Satisfied just with the records from the classic topic
    val fetchOffset = 15L  // fetch offset below the high watermark
    val hwm = fetchOffset + 10L
    val maxWaitMs = 10L
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(RECORDS.sizeInBytes()) // first half of the bytes available from diskless
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(
        Errors.NONE,
        hwm, 0L,  // log offset range
        RECORDS,
        Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)
    )
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      // spy to inject readFromLog mock
      spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp)))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // Prepare the classic topic partition response
    doReturn(Seq(classicTopicPartition ->
      new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
        Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
      ))
    ).when(replicaManager).readFromLog(any(), any(), any(), any())
    val partition = mock(classOf[Partition])
    val endOffset = new LogOffsetMetadata(11L, 0L, RECORDS.sizeInBytes())  // next half of bytes available from classic
    val offsetSnapshot = new LogOffsetSnapshot(0L, endOffset, endOffset, endOffset)
    when(partition.fetchOffsetSnapshot(any(), any())).thenReturn(offsetSnapshot)
    doReturn(partition)
      .when(replicaManager).getPartitionOrException(classicTopicPartition.topicPartition())

    // When we try to fetch messages from both topic types partitions with a consumer fetch
    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty()),
      classicTopicPartition -> new PartitionData(classicTopicPartition.topicId(), 1L, 0L, 123, Optional.empty()),
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
    }
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    // Then we should get a response with the both topic types data
    assertNotNull(responseData)
    assertEquals(2, responseData.size)
    // diskless topic partition data
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    // classic topic partition data
    val classicPartitionResponse = responseData(classicTopicPartition)
    assertEquals(Errors.NONE, classicPartitionResponse.error)
    assertEquals(0L, classicPartitionResponse.logStartOffset)
    assertEquals(10L, classicPartitionResponse.highWatermark)
    assertEquals(RECORDS, classicPartitionResponse.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessLessThanMinBytes(): Unit = {
    // Given
    val minBytes = Int.MaxValue  // Set minBytes to a value larger than the size of the records to ensure it does not satisfy minBytes
    val fetchOffset = 15L
    val hwm = fetchOffset  // high watermark is the same as fetch offset, so no new data available
    val maxWaitMs = 1000L  // wait enough for delayed fetch to expire
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(RECORDS.sizeInBytes())
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(Errors.NONE, fetchOffset - 10L, 0L, RECORDS, Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false))
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty())
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val latch = new CountDownLatch(1)
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
      latch.countDown()
    }
    // Ensure no delayed fetch is in the purgatory before we start
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())
    // When we try to fetch messages from the diskless topic partition with a consumer fetch
    // and the response does not satisfy minBytes, it should be delayed in the purgatory
    // until the delayed fetch expires.
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    assertNull(responseData)
    assertEquals(1, replicaManager.delayedFetchPurgatory.numDelayed())

    latch.await(10, TimeUnit.SECONDS) // Wait for the delayed fetch to expire
    replicaManager.delayedFetchPurgatory.checkAndComplete(new TopicPartitionOperationKey(disklessTopicPartition.topicPartition()))
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())
    assertNotNull(responseData)
    assertEquals(1, responseData.size)
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchDisklessAndClassicLessThanMinBytes(): Unit = {
    // Given
    val minBytes = Int.MaxValue  // Set minBytes to a value larger than the size of the records to ensure it does not satisfy minBytes
    val fetchOffset = 15L
    val hwm = fetchOffset  // high watermark is the same as fetch offset, so no new data available
    val maxWaitMs = 1000L  // wait enough for delayed fetch to expire
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val batchMetadata = mock(classOf[BatchMetadata])
    when(batchMetadata.topicIdPartition()).thenReturn(disklessTopicPartition)
    val batch = mock(classOf[BatchInfo])
    when(batch.metadata()).thenReturn(batchMetadata)
    val findBatchResponse = mock(classOf[FindBatchResponse])
    when(findBatchResponse.batches()).thenReturn(util.List.of(batch))
    when(findBatchResponse.highWatermark()).thenReturn(hwm)
    when(findBatchResponse.estimatedByteSize(fetchOffset)).thenReturn(minBytes - 10L)
    when(findBatchResponse.errors()).thenReturn(Errors.NONE)
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenReturn(util.List.of(findBatchResponse))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(Errors.NONE, 10L, 0L, RECORDS, Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false))
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp)))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // Prepare the classic topic partition response
    doReturn(Seq(classicTopicPartition ->
      new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
        Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
      ))
    ).when(replicaManager).readFromLog(any(), any(), any(), any())
    val partition = mock(classOf[Partition])
    val endOffset = new LogOffsetMetadata(11L, 0L, RECORDS.sizeInBytes())  // next half of bytes available from classic
    val offsetSnapshot = new LogOffsetSnapshot(0L, endOffset, endOffset, endOffset)
    when(partition.fetchOffsetSnapshot(any(), any())).thenReturn(offsetSnapshot)
    doReturn(partition)
      .when(replicaManager).getPartitionOrException(classicTopicPartition.topicPartition())

    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val disklessPartitionData = new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty())
    val classicPartitionData = new PartitionData(classicTopicPartition.topicId(), 1L, 0L, 123, Optional.empty())
    val fetchInfos = Seq(
      disklessTopicPartition -> disklessPartitionData,
      classicTopicPartition -> classicPartitionData,
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val latch = new CountDownLatch(1)
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
      latch.countDown()
    }
    // Ensure no delayed fetch is in the purgatory before we start
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())
    // When we try to fetch messages from both types of topic partitions with a consumer fetch
    // and the response does not satisfy minBytes, it should be delayed in the purgatory
    // until the delayed fetch expires.
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    assertNull(responseData)
    assertEquals(1, replicaManager.delayedFetchPurgatory.numDelayed())

    latch.await(10, TimeUnit.SECONDS) // Wait for the delayed fetch to expire
    replicaManager.delayedFetchPurgatory.checkAndComplete(new TopicPartitionOperationKey(disklessTopicPartition.topicPartition()))
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())
    assertNotNull(responseData)
    assertEquals(2, responseData.size)
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    val classicPartitionResponse = responseData(classicTopicPartition)
    assertEquals(Errors.NONE, classicPartitionResponse.error)
    assertEquals(0L, classicPartitionResponse.logStartOffset)
    assertEquals(10L, classicPartitionResponse.highWatermark)
    assertEquals(RECORDS, classicPartitionResponse.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchFailingDisklessAndValidClassicLessThanMinBytes(): Unit = {
    // Given
    val minBytes = Int.MaxValue  // Set minBytes to a value larger than the size of the records to ensure it does not satisfy minBytes
    val fetchOffset = 15L
    val maxWaitMs = 1000L  // wait enough for delayed fetch to expire
    val maxBytes = 10

    // Prepare the FindBatchResponse to be returned by the ControlPlane when it tries to complete the delayed fetch.
    val cp = mock(classOf[ControlPlane])
    when(cp.findBatches(any(), any(), any())).thenThrow(new ControlPlaneException("Error in control plane"))

    // Prepare the FetchHandler response to be called when the forceComplete method is invoked.
    val disklessResponse = Map(disklessTopicPartition ->
      new FetchPartitionData(Errors.KAFKA_STORAGE_ERROR, -1, -1, MemoryRecords.EMPTY, Optional.empty, OptionalLong.empty, Optional.empty, OptionalInt.empty, false))
    val fetchHandlerCtor: MockedConstruction[FetchHandler] = mockFetchHandler(disklessResponse)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), controlPlane = Some(cp)))
    } finally {
      fetchHandlerCtor.close()
    }

    try {
    // Prepare the classic topic partition response
    doReturn(Seq(classicTopicPartition ->
      new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(1L, 0L, 0), RECORDS),
        Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.NONE
      ))
    ).when(replicaManager).readFromLog(any(), any(), any(), any())
    val partition = mock(classOf[Partition])
    val endOffset = new LogOffsetMetadata(11L, 0L, RECORDS.sizeInBytes())  // next half of bytes available from classic
    val offsetSnapshot = new LogOffsetSnapshot(0L, endOffset, endOffset, endOffset)
    when(partition.fetchOffsetSnapshot(any(), any())).thenReturn(offsetSnapshot)
    doReturn(partition)
      .when(replicaManager).getPartitionOrException(classicTopicPartition.topicPartition())

    val fetchParams = new FetchParams(
      -1, -1L, // not follower fetch
      maxWaitMs, minBytes, maxBytes, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val disklessPartitionData = new PartitionData(disklessTopicPartition.topicId(), fetchOffset, 0L, 123, Optional.empty())
    val classicPartitionData = new PartitionData(classicTopicPartition.topicId(), 1L, 0L, 123, Optional.empty())
    val fetchInfos = Seq(
      disklessTopicPartition -> disklessPartitionData,
      classicTopicPartition -> classicPartitionData,
    )
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    val latch = new CountDownLatch(1)
    val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
      responseData = response.toMap
      latch.countDown()
    }
    // Ensure no delayed fetch is in the purgatory before we start
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())
    // When we try to fetch messages from both types of topic partitions with a consumer fetch
    // and the response does not satisfy minBytes, it should be delayed in the purgatory
    // until the delayed fetch expires.
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)
    assertEquals(0, replicaManager.delayedFetchPurgatory.numDelayed())

    latch.await(10, TimeUnit.SECONDS) // Wait for the delayed fetch to expire
    assertNotNull(responseData)
    assertEquals(2, responseData.size)
    assertEquals(disklessResponse(disklessTopicPartition), responseData(disklessTopicPartition))
    val classicPartitionResponse = responseData(classicTopicPartition)
    assertEquals(Errors.NONE, classicPartitionResponse.error)
    assertEquals(0L, classicPartitionResponse.logStartOffset)
    assertEquals(10L, classicPartitionResponse.highWatermark)
    assertEquals(RECORDS, classicPartitionResponse.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochDisklessWithControlPlaneError(): Unit = {
    val errorResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.of(new UnknownTopicOrPartitionException("not found")),
      Optional.empty()
    )

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(errorResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    val requestedEpochInfo = Seq(
      new OffsetForLeaderTopic()
        .setTopic(disklessTopicPartition.topic())
        .setPartitions(util.List.of(
          new OffsetForLeaderPartition()
            .setPartition(disklessTopicPartition.partition())
            .setLeaderEpoch(0)
        ))
    )

    val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

    assertEquals(1, result.size)
    val topicResult = result.head
    assertEquals(disklessTopicPartition.topic(), topicResult.topic())
    assertEquals(1, topicResult.partitions().size())
    val partitionResult = topicResult.partitions().get(0)
    assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code, partitionResult.errorCode())
    assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET, partitionResult.endOffset())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochSwitchPendingUsesLocalLog(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(101L, partitionResult.endOffset())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The metadata routing sends clients to any alive ISR member while the switch is pending.
  @Test
  def testLastOffsetForLeaderEpochSwitchPendingAnswersOnInSyncFollower(): Unit = {
    val partitionResult = pendingSwitchFollowerOffsetForLeaderEpoch(inIsr = true, requestedEpoch = 0)

    assertEquals(Errors.NONE.code, partitionResult.errorCode())
    assertEquals(101L, partitionResult.endOffset())
    assertEquals(0, partitionResult.leaderEpoch())
  }

  @Test
  def testLastOffsetForLeaderEpochSwitchPendingRejectsFollowerOutsideIsr(): Unit = {
    val partitionResult = pendingSwitchFollowerOffsetForLeaderEpoch(inIsr = false, requestedEpoch = 0)

    assertEquals(Errors.NOT_LEADER_OR_FOLLOWER.code, partitionResult.errorCode())
  }

  // A consumer reads an undefined end offset as a truncation and resets its position.
  @Test
  def testLastOffsetForLeaderEpochSwitchPendingRejectsEpochAboveTheLogOfInSyncFollower(): Unit = {
    val partitionResult = pendingSwitchFollowerOffsetForLeaderEpoch(inIsr = true, requestedEpoch = 1)

    assertEquals(Errors.NOT_LEADER_OR_FOLLOWER.code, partitionResult.errorCode())
  }

  /**
   * Returns the answer of a follower of a pending partition. Its log holds offsets 0 to 100 in leader
   * epoch 0, and it follows a leader in epoch 1 without a record of that epoch.
   */
  private def pendingSwitchFollowerOffsetForLeaderEpoch(inIsr: Boolean, requestedEpoch: Int): EpochEndOffset = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      val localBrokerId = replicaManager.config.brokerId
      val remoteLeaderId = localBrokerId + 1
      partition.makeFollower(
        partitionRegistration(
          remoteLeaderId,
          leaderEpoch = 1,
          isr = if (inIsr) Array(remoteLeaderId, localBrokerId) else Array(remoteLeaderId),
          partitionEpoch = 1,
          replicas = Array(localBrokerId, remoteLeaderId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        Some(disklessTopicPartition.topicId()))
      assertFalse(partition.isLeader)
      assertEquals(util.List.of(new EpochEntry(0, 0L)), partition.localLogOrException.leaderEpochCache.epochEntries)
      val metadataView = replicaManager.inklessMetadataView()
      when(metadataView.getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(metadataView.isReplicaInIsr(disklessTopicPartition.topicPartition(), localBrokerId)).thenReturn(inIsr)

      val result = replicaManager.lastOffsetForLeaderEpoch(Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(requestedEpoch)
          ))
      ))

      verify(jobMock, never()).add(any(), any())
      result.head.partitions().get(0)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAtSwitchBoundaryUsesLocalLog(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(101L, partitionResult.endOffset())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAtSwitchBoundaryUsesFollowerLocalLog(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      val remoteLeaderId = replicaManager.config.brokerId + 1
      partition.makeFollower(
        partitionRegistration(
          remoteLeaderId,
          leaderEpoch = 1,
          isr = Array(remoteLeaderId, replicaManager.config.brokerId),
          partitionEpoch = 1,
          replicas = Array(replicaManager.config.brokerId, remoteLeaderId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        Some(disklessTopicPartition.topicId()))
      assertFalse(partition.isLeader)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(101L, partitionResult.endOffset())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAnswersSealForLostClassicEpochOnFollower(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      val remoteLeaderId = replicaManager.config.brokerId + 1
      partition.makeFollower(
        partitionRegistration(
          remoteLeaderId,
          leaderEpoch = 1,
          isr = Array(remoteLeaderId, replicaManager.config.brokerId),
          partitionEpoch = 1,
          replicas = Array(replicaManager.config.brokerId, remoteLeaderId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        Some(disklessTopicPartition.topicId()))
      assertFalse(partition.isLeader)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(disklessTopicPartition.topicPartition())).thenReturn(4)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(disklessTopicPartition.topicPartition())).thenReturn(4)
      // The partition lost every record of epoch 1 before it sealed. A follower caches the epochs
      // of the batches it appends, so its cache has no epoch above 1 and no end offset for it.
      assertEquals(util.List.of(new EpochEntry(0, 0L)), partition.localLogOrException.leaderEpochCache.epochEntries)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(1)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(101L, partitionResult.endOffset())
      assertEquals(1, partitionResult.leaderEpoch())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAtSwitchBoundaryRejectsLaggingFollowerLocalLog(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 50L)
      val remoteLeaderId = replicaManager.config.brokerId + 1
      partition.makeFollower(
        partitionRegistration(
          remoteLeaderId,
          leaderEpoch = 1,
          isr = Array(remoteLeaderId),
          partitionEpoch = 1,
          replicas = Array(replicaManager.config.brokerId, remoteLeaderId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        Some(disklessTopicPartition.topicId()))
      assertFalse(partition.isLeader)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NOT_LEADER_OR_FOLLOWER.code, partitionResult.errorCode())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridRejectsClassicEpochOnPhaseTwoLeaderWithEmptyLog(): Unit = {
    // A replica that a reassignment adds in phase 2 leads with an empty log.
    assertPhaseTwoLeaderBelowSealRejectsClassicEpochs(localEndOffset = 0L)
  }

  @Test
  def testLastOffsetForLeaderEpochHybridRejectsClassicEpochOnPhaseTwoLeaderWithLogBelowSeal(): Unit = {
    // A replica that lagged in phase 1 leads in phase 2 with a log that ends in the last classic epoch.
    assertPhaseTwoLeaderBelowSealRejectsClassicEpochs(localEndOffset = 50L)
  }

  private def assertPhaseTwoLeaderBelowSealRejectsClassicEpochs(localEndOffset: Long): Unit = {
    val seal = 101L
    val disklessEndOffset = 200L
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, disklessEndOffset, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset)
      val phaseTwoLeaderEpoch = 6
      partition.makeLeader(
        partitionRegistration(
          replicaManager.config.brokerId,
          leaderEpoch = phaseTwoLeaderEpoch,
          isr = Array(replicaManager.config.brokerId),
          partitionEpoch = 1,
          replicas = Array(replicaManager.config.brokerId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        None)
      val tp = disklessTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(seal)
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(5)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(tp)).thenReturn(4)
      val log = partition.localLogOrException
      // makeLeader maps the current leader epoch to the log end offset, which is below the seal.
      assertEquals(new EpochEntry(phaseTwoLeaderEpoch, localEndOffset), log.leaderEpochCache.epochEntries.asScala.last)

      def lookup(leaderEpoch: Int): EpochEndOffset =
        replicaManager.lastOffsetForLeaderEpoch(Seq(
          new OffsetForLeaderTopic()
            .setTopic(disklessTopicPartition.topic())
            .setPartitions(util.List.of(
              new OffsetForLeaderPartition()
                .setPartition(disklessTopicPartition.partition())
                .setLeaderEpoch(leaderEpoch)
            ))
        )).head.partitions().get(0)

      def assertClassicEpochsRejected(): Unit =
        for (classicEpoch <- Seq(0, 2, 3)) {
          val result = lookup(classicEpoch)
          assertEquals(Errors.NOT_LEADER_OR_FOLLOWER.code, result.errorCode(), s"classic epoch $classicEpoch")
          assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET, result.endOffset(), s"classic epoch $classicEpoch")
        }

      assertClassicEpochsRejected()
      // The first truncation of the consolidation fetcher drops the epoch that makeLeader assigned at the
      // log end offset. The epoch of the last local record then ends at the log end offset.
      partition.truncateTo(localEndOffset, isFuture = false)
      assertClassicEpochsRejected()
      verify(jobMock, never()).add(any(), any())

      // A diskless epoch doesn't depend on the local classic log.
      val disklessEpochResult = lookup(4)
      assertEquals(Errors.NONE.code, disklessEpochResult.errorCode())
      assertEquals(disklessEndOffset, disklessEpochResult.endOffset())

      // Consolidation rebuilds the log from remote storage: it starts at the seal with the classic epochs.
      log.truncateFullyAndStartAt(seal, Optional.empty())
      log.leaderEpochCache.assign(util.List.of(new EpochEntry(0, 0L), new EpochEntry(2, 60L)))
      val epochZeroResult = lookup(0)
      assertEquals(Errors.NONE.code, epochZeroResult.errorCode())
      assertEquals(60L, epochZeroResult.endOffset())
      val lastClassicEpochResult = lookup(2)
      assertEquals(Errors.NONE.code, lastClassicEpochResult.errorCode())
      assertEquals(seal, lastClassicEpochResult.endOffset())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridFallsBackToDisklessWhenClassicLogCannotAnswer(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(200L, partitionResult.endOffset())
      verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
      verify(jobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAnswersSealForClassicEpochThatEndsPastSeal(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      // The local log has a classic record at the seal, so classic epoch 0 ends past the seal there.
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(disklessTopicPartition.topicPartition())).thenReturn(4)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(disklessTopicPartition.topicPartition())).thenReturn(4)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(100L, partitionResult.endOffset())
      assertEquals(0, partitionResult.leaderEpoch())
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridAsksDisklessForEpochOfSealCommit(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      // The sealed leader aborts an open transaction with a marker in the leader epoch of the seal
      // commit, which is also the initial diskless leader epoch. The classic log maps that epoch
      // to the seal.
      val partition = setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      val log = partition.localLogOrException
      log.appendAsLeader(MemoryRecords.withRecords(0L, Compression.NONE, 1, new SimpleRecord("marker".getBytes)), 1)
      log.updateHighWatermark(102L)
      assertEquals(OptionalInt.of(1), log.leaderEpochCache.epochForOffset(101L))
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(102L)
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(disklessTopicPartition.topicPartition()))
        .thenReturn(1)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(disklessTopicPartition.topicPartition()))
        .thenReturn(1)

      def endOffsetFor(leaderEpoch: Int): Long = {
        val result = replicaManager.lastOffsetForLeaderEpoch(Seq(
          new OffsetForLeaderTopic()
            .setTopic(disklessTopicPartition.topic())
            .setPartitions(util.List.of(
              new OffsetForLeaderPartition()
                .setPartition(disklessTopicPartition.partition())
                .setLeaderEpoch(leaderEpoch)
            ))
        ))
        val partitionResult = result.head.partitions().get(0)
        assertEquals(Errors.NONE.code, partitionResult.errorCode())
        partitionResult.endOffset()
      }

      // Epoch 0 is below the initial diskless leader epoch, so the classic log answers it.
      assertEquals(101L, endOffsetFor(0))
      verify(jobMock, never()).add(any(), any())
      // Epoch 1 is the initial diskless leader epoch. A consumer past the seal has it.
      assertEquals(200L, endOffsetFor(1))
      verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridFloorsDisklessEndOffsetAtSeal(): Unit = {
    // A control-plane placeholder row reports end offset 0 for a partition with a committed seal.
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(101L)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(disklessTopicPartition.topicPartition()))
        .thenReturn(1)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(1)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(101L, partitionResult.endOffset())
      verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
      verify(jobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridFallsBackToDisklessWhenClassicOffsetIsUndefined(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](1))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(1)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(200L, partitionResult.endOffset())
      verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
      verify(jobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochHybridInvalidSwitchOffsetReturnsError(): Unit = {
    val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    try {
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(-3L)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, partitionResult.errorCode())
      assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET, partitionResult.endOffset())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochDisklessWithoutFetchOffsetHandlerReturnsError(): Unit = {
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      inklessSharedStateEnabled = false)
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(0)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.UNKNOWN_SERVER_ERROR.code, partitionResult.errorCode())
      assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET, partitionResult.endOffset())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testLastOffsetForLeaderEpochDisklessUndefinedEpochDoesNotFetchOffset(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    var fetchOffsetHandlerMock: FetchOffsetHandler = null
    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        fetchOffsetHandlerMock = handlerMock
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val requestedEpochInfo = Seq(
        new OffsetForLeaderTopic()
          .setTopic(disklessTopicPartition.topic())
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(disklessTopicPartition.partition())
              .setLeaderEpoch(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH)
          ))
      )

      val result = replicaManager.lastOffsetForLeaderEpoch(requestedEpochInfo)

      val partitionResult = result.head.partitions().get(0)
      assertEquals(Errors.NONE.code, partitionResult.errorCode())
      assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET, partitionResult.endOffset())
      assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH, partitionResult.leaderEpoch())
      verify(fetchOffsetHandlerMock, never()).createJob()
      verify(jobMock, never()).add(any(), any())
      verify(jobMock, never()).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetPureDisklessRoutesToDisklessPathWhenNoSwitch(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val taskFuture = new CompletableFuture[OffsetResultHolder.FileRecordsOrError]()
    when(jobMock.add(any[TopicPartition], any[ListOffsetsPartition])).thenReturn(taskFuture)
    when(jobMock.newCancelHandle(any())).thenReturn(CompletableFuture.completedFuture(null))

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = false))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    // No switch — pure diskless: classicToDisklessStartOffset == -1. Combined with managed
    // replicas disabled, the router falls into case 1 and routes the lookup to the diskless
    // control plane.
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

    // Complete the diskless task with a successful offset before invoking fetchOffset so the
    // callback can resolve synchronously.
    taskFuture.complete(new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0)))))

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(200L, partitionResponse.offset())

    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(replicaManager, never()).fetchOffsetForTimestamp(any(), anyLong(), any(), any(), anyBoolean())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetLatestUsesClassicPathWhenSwitchPending(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 50L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(50L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetLatestUsesDisklessPathWhenSwitchComplete(): Unit = {
    val successResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](0))))

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(successResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(200L, partitionResponse.offset())

    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(replicaManager, never()).fetchOffsetForTimestamp(any(), anyLong(), any(), any(), anyBoolean())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The job of a multi-topic request waits in the queue while the controller deletes one of its topics.
  @Test
  def testFetchOffsetDeletedTopicKeepsLookupOfOtherTopic(): Unit = {
    val deleted = new TopicIdPartition(Uuid.randomUuid(), 0, "deleted")
    val live = new TopicIdPartition(Uuid.randomUuid(), 0, "live")

    val metadataView = Mockito.mock(classOf[MetadataView])
    when(metadataView.isDisklessTopic(any())).thenReturn(true)
    when(metadataView.getTopicId(deleted.topic)).thenReturn(deleted.topicId)
    when(metadataView.getTopicId(live.topic)).thenReturn(live.topicId)
    val controlPlane = Mockito.mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(any())).thenAnswer { invocation =>
      invocation.getArgument[util.List[CpListOffsetsRequest]](0).asScala.map { request =>
        if (request.topicIdPartition == deleted) CpListOffsetsResponse.unknownTopicOrPartition(deleted)
        else CpListOffsetsResponse.success(live, RecordBatch.NO_TIMESTAMP, 42L)
      }.asJava
    }
    @volatile var queuedTask: FutureTask[Void] = null
    val executor = Mockito.mock(classOf[ExecutorService])
    when(executor.submit(any[Runnable]())).thenAnswer { invocation =>
      queuedTask = new FutureTask[Void](invocation.getArgument[Runnable](0), null)
      queuedTask
    }
    val job = new FetchOffsetHandler.Job(metadataView, controlPlane, Mockito.mock(classOf[CrossTierLogStartCache]),
      executor, Time.SYSTEM, Mockito.mock(classOf[InklessFetchOffsetMetrics]))

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(job)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(deleted.topic, live.topic)))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
      def latest(tp: TopicIdPartition) = new ListOffsetsTopic().setName(tp.topic)
        .setPartitions(util.List.of(new ListOffsetsPartition().setPartitionIndex(tp.partition)
          .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP).setCurrentLeaderEpoch(0)))

      @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
      replicaManager.fetchOffset(Seq(latest(deleted), latest(live)), Set.empty, IsolationLevel.READ_UNCOMMITTED,
        ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
        (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
        (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r)
      assertNull(responseTopics)
      assertNotNull(queuedTask)

      when(replicaManager.inklessMetadataView().isDisklessTopic(deleted.topic)).thenReturn(false)
      doThrow(new UnknownTopicOrPartitionException("deleted"))
        .when(replicaManager).getPartitionOrException(deleted.topicPartition)
      replicaManager.delayedRemoteListOffsetsPurgatory.checkAndComplete(new TopicPartitionOperationKey(deleted.topicPartition))

      queuedTask.run()

      assertNotNull(responseTopics)
      val byTopic = responseTopics.asScala.map(t => t.name -> t.partitions.get(0)).toMap
      assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code, byTopic(deleted.topic).errorCode)
      assertEquals(Errors.NONE.code, byTopic(live.topic).errorCode)
      assertEquals(42L, byTopic(live.topic).offset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // A consumer that takes its position and epoch from ListOffsets validates them with OffsetsForLeaderEpoch at the
  // next leader epoch change. The control plane answers with the placeholder epoch 0, a classic epoch.
  @Test
  def testFetchOffsetLatestOnSwitchedPartitionReturnsAnEpochThatKeepsThePosition(): Unit = {
    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 150L, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true)
    } finally {
      fetchOffsetHandlerCtor.close()
    }
    try {
      val tp = disklessTopicPartition.topicPartition()
      // The classic prefix [0, 101) is in leader epoch 0. Phase 2 moved the diskless leader epoch from 1 to 2.
      setupHybridLeaderPartition(replicaManager, disklessTopicPartition, localEndOffset = 101L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(101L)
      when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(tp)).thenReturn(1)
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(2)

      @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
      replicaManager.fetchOffset(
        Seq(new ListOffsetsTopic()
          .setName(tp.topic)
          .setPartitions(util.List.of(new ListOffsetsPartition()
            .setPartitionIndex(tp.partition)
            .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)
            .setCurrentLeaderEpoch(ListOffsetsResponse.UNKNOWN_EPOCH)))),
        Set.empty, IsolationLevel.READ_UNCOMMITTED, ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0,
        ApiKeys.LIST_OFFSETS.latestVersion,
        (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
        (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r)

      assertNotNull(responseTopics)
      val listOffsets = responseTopics.asScala.head.partitions().get(0)
      assertEquals(Errors.NONE.code, listOffsets.errorCode())
      assertEquals(150L, listOffsets.offset())
      assertEquals(2, listOffsets.leaderEpoch())

      val epochEndOffset = replicaManager.lastOffsetForLeaderEpoch(Seq(
        new OffsetForLeaderTopic()
          .setTopic(tp.topic)
          .setPartitions(util.List.of(
            new OffsetForLeaderPartition()
              .setPartition(tp.partition)
              .setLeaderEpoch(listOffsets.leaderEpoch())))
      )).head.partitions().get(0)
      assertEquals(Errors.NONE.code, epochEndOffset.errorCode())
      assertTrue(epochEndOffset.endOffset() >= listOffsets.offset(),
        s"end offset ${epochEndOffset.endOffset()} below the position ${listOffsets.offset()} truncates the consumer")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetEarliestUsesClassicPathWhenSwitchPending(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetEarliestUsesDisklessPathWhenSwitchCompleteAndManagedReplicasEnabled(): Unit = {
    val successResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(successResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(replicaManager, never()).fetchOffsetForTimestamp(any(), anyLong(), any(), any(), anyBoolean())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetEarliestUsesDisklessPathWhenSwitchCompleteAndManagedReplicasDisabled(): Unit = {
    val successResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(successResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = false))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(replicaManager, never()).fetchOffsetForTimestamp(any(), anyLong(), any(), any(), anyBoolean())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetEarliestUsesClassicPathWhenSwitchCompleteAndClassicHasData(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    // Stub the local log so classicHasData is true (logStartOffset < classicToDisklessStartOffset).
    val unifiedLogMock = mock(classOf[UnifiedLog])
    when(unifiedLogMock.logStartOffset).thenReturn(0L)
    val logManagerMock = mock(classOf[LogManager])
    when(logManagerMock.getLog(ArgumentMatchers.eq(disklessTopicPartition.topicPartition())))
      .thenReturn(Optional.of(unifiedLogMock))
    doReturn(logManagerMock).when(replicaManager).logManager

    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.EARLIEST_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetEarliestLocalAlwaysUsesClassicWhenSwitchComplete(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 8.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetLatestTieredAlwaysUsesClassicWhenSwitchComplete(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 0L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.LATEST_TIERED_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 9.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(0L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampUsesClassicPathOnMatch(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    // Classic returns a real match at offset 42 for the requested timestamp.
    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(123L, 42L, Optional.of[Integer](0))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(42L, partitionResponse.offset())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampFallsBackToDisklessOnNoMatch(): Unit = {
    val disklessSuccess = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(456L, 200L, Optional.of[Integer](1))))

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessSuccess))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)
    // The classic lookup is stubbed; the router still reads the end of the local log, which reaches the seal.
    givenLocalLogEndingAt(replicaManager, disklessTopicPartition, 100L)

    // Classic returns no match (empty result, no error).
    val emptyResultHolder = new OffsetResultHolder(Optional.empty[FileRecords.TimestampAndOffset]())
    doReturn(emptyResultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(200L, partitionResponse.offset())
    assertEquals(456L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampPropagatesClassicError(): Unit = {
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    // Classic raises NotLeaderOrFollower (a real error). classicFetchOffset converts it to a
    // response with errorCode = NOT_LEADER_OR_FOLLOWER which must be propagated to the client.
    doThrow(new org.apache.kafka.common.errors.NotLeaderOrFollowerException("not leader"))
      .when(replicaManager).fetchOffsetForTimestamp(
        ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 1.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NOT_LEADER_OR_FOLLOWER.code, partitionResponse.errorCode())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampBatchesDisklessFallbackWhenClassicRemoteSyncEmpty(): Unit = {
    // Classic delegates to a remote/tiered lookup whose taskFuture is *already complete* by the
    // time route() inspects it (e.g. RLM short-circuits or hits a metadata cache). withFallback's
    // thenCompose then runs the fallback factory synchronously on the request thread, before
    // ReplicaManager.fetchOffset has called job.start(), so the diskless fallback can be added
    // to the existing per-request job and batched with the rest of the request — no fresh job
    // and no extra control-plane RPC are needed.
    val emptyClassicRemoteResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.empty())
    val classicRemoteTaskFuture =
      CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](emptyClassicRemoteResult)
    val classicRemoteJobFuture = new CompletableFuture[Void]()
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      classicRemoteJobFuture, classicRemoteTaskFuture)

    val disklessSuccess = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(456L, 200L, Optional.of[Integer](1))))

    val batchJobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(batchJobMock.mustHandle(any())).thenReturn(true)
    when(batchJobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessSuccess))
    when(batchJobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(batchJobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(batchJobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)
    // The classic lookup is stubbed; the router still reads the end of the local log, which reaches the seal.
    givenLocalLogEndingAt(replicaManager, disklessTopicPartition, 100L)

    // Classic returns a holder pointing at a pre-completed async remote-storage lookup.
    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(200L, partitionResponse.offset())
    assertEquals(456L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    // The diskless fallback was batched into the per-request job rather than into a fresh one;
    // exactly one job (the outer batch) was created and started exactly once.
    verify(batchJobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(batchJobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampFallsBackToDisklessOnNewJobWhenClassicRemoteAsync(): Unit = {
    // Classic delegates to an async remote/tiered lookup whose taskFuture is *not yet complete*
    // when route() inspects it. withFallback's thenCompose lambda will therefore fire later, on
    // the thread that completes the classic future, by which point the per-request job has
    // already been started by ReplicaManager.fetchOffset. The diskless fallback must use a
    // fresh, independently-started job.
    val classicRemoteTaskFuture = new CompletableFuture[OffsetResultHolder.FileRecordsOrError]()
    val classicRemoteJobFuture = new CompletableFuture[Void]()
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      classicRemoteJobFuture, classicRemoteTaskFuture)

    val disklessSuccess = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(456L, 200L, Optional.of[Integer](1))))

    val batchJobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(batchJobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(batchJobMock).start()

    // Fallback job created on demand once the async classic future completes empty.
    val fallbackJobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(fallbackJobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessSuccess))
    when(fallbackJobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(fallbackJobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        // First createJob() is the outer batch; second is the diskless fallback created when
        // the async classic remote future eventually completes empty.
        when(handlerMock.createJob()).thenReturn(batchJobMock, fallbackJobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)
    // The classic lookup is stubbed; the router still reads the end of the local log, which reaches the seal.
    givenLocalLogEndingAt(replicaManager, disklessTopicPartition, 100L)

    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    // Classic future hasn't completed yet → response is parked in the purgatory and the
    // fallback hasn't fired. The outer batch job was started; the fallback job has not been
    // created yet.
    assertNull(responseTopics)
    verify(batchJobMock, never()).add(any(), any())
    verify(batchJobMock).start()
    verify(fallbackJobMock, never()).add(any(), any())
    verify(fallbackJobMock, never()).start()

    // Now complete the classic remote future as empty. This drives the fallback chain
    // synchronously on this thread, which creates and starts the fresh fallback job and
    // ultimately fires the response callback via the purgatory's checkAndComplete hook.
    val emptyClassicRemoteResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.empty())
    classicRemoteTaskFuture.complete(emptyClassicRemoteResult)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(200L, partitionResponse.offset())
    assertEquals(456L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    // The outer batch job was never used to add a partition because classic returned async.
    verify(batchJobMock, never()).add(any(), any())
    // The diskless fallback was issued on a fresh job created on demand.
    verify(fallbackJobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(fallbackJobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampForwardsClassicRemoteHit(): Unit = {
    // Classic delegates to an async (remote/tiered) lookup that resolves with a real
    // timestamp/offset hit. The wrapper must forward it as-is and never touch diskless.
    val classicRemoteHit = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(789L, 42L, Optional.of[Integer](3))))
    val classicRemoteTaskFuture =
      CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](classicRemoteHit)
    val classicRemoteJobFuture = new CompletableFuture[Void]()
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      classicRemoteJobFuture, classicRemoteTaskFuture)

    val batchJobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(batchJobMock.mustHandle(any())).thenReturn(true)
    doNothing().when(batchJobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(batchJobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(42L, partitionResponse.offset())
    assertEquals(789L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    // No diskless fallback should fire when classic remote answered authoritatively.
    verify(batchJobMock, never()).add(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetMaxTimestampFallsBackToClassicWhenDisklessEmpty(): Unit = {
    // Diskless reports a genuine empty result (no exception, no offset) → fall back to classic.
    val emptyDisklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.empty())

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(emptyDisklessResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    // Classic returns a successful timestamp/offset that the helper substitutes into the
    // wrapped diskless future before completing the purgatory.
    val resultHolder = new OffsetResultHolder(
      Optional.of(new FileRecords.TimestampAndOffset(123L, 7L, Optional.of[Integer](2))))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.MAX_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(7L, partitionResponse.offset())
    assertEquals(123L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetFallsBackToClassicRemoteStorageWhenDisklessEmpty(): Unit = {
    // Diskless reports a genuine empty result. Classic delegates to an async remote-storage lookup
    // (e.g. the matching offset has been tiered). The wrapper must chain the remote future into
    // the wrapped future so the offset is surfaced to the client.
    val emptyDisklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.empty())

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(emptyDisklessResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    // Classic returns a holder that points at an async remote-storage task already resolved with a
    // successful timestamp/offset; the wrapper must chain it through.
    val remoteResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(789L, 42L, Optional.of[Integer](3))))
    val remoteTaskFuture = CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](remoteResult)
    val remoteJobFuture = new CompletableFuture[Void]()
    val remoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      remoteJobFuture, remoteTaskFuture)
    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(remoteHolder))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.MAX_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    assertEquals(42L, partitionResponse.offset())
    assertEquals(789L, partitionResponse.timestamp())

    verify(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())
    verify(jobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetMaxTimestampClassicRemoteEmptyWithMaybeOffsetsErrorSurfacesError(): Unit = {
    // Diskless empty → fall back to classic. Classic delegates to an async remote-storage lookup
    // that completes empty AND carries a pending maybeOffsetsError. The wrapper must apply the
    // same semantics as DelayedRemoteListOffsets and surface the version-mapped error in the
    // response, even though the classic metadata is no longer attached to the wrapped status.
    val emptyDisklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(), Optional.empty())
    val emptyClassicRemoteResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(), Optional.empty())

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(emptyDisklessResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val classicRemoteTaskFuture =
      CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](emptyClassicRemoteResult)
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      new CompletableFuture[Void](), classicRemoteTaskFuture)

    val pendingError = new org.apache.kafka.common.errors.OffsetNotAvailableException("retry later")
    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    resultHolder.maybeOffsetsError(Optional.of(pendingError))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.MAX_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.OFFSET_NOT_AVAILABLE.code, partitionResponse.errorCode())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetMaxTimestampClassicRemoteHitBeyondLastFetchableOffsetSurfacesError(): Unit = {
    // Diskless empty → fall back to classic. Classic returns a remote async lookup with a
    // lastFetchableOffset clamp AND a pending maybeOffsetsError. The remote completes with a hit
    // beyond the clamp, which must be surfaced as the pending error rather than as the offset.
    val emptyDisklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(), Optional.empty())
    // Classic remote returns a hit at offset 100, but lastFetchableOffset is 50 → clamped.
    val classicRemoteHit = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(123L, 100L, Optional.of[Integer](2))))

    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.mustHandle(any())).thenReturn(true)
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(emptyDisklessResult))
    when(jobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(jobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)

    val classicRemoteTaskFuture =
      CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](classicRemoteHit)
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      new CompletableFuture[Void](), classicRemoteTaskFuture)

    val pendingError = new org.apache.kafka.common.errors.OffsetNotAvailableException("not yet")
    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    resultHolder.lastFetchableOffset(Optional.of(50L))
    resultHolder.maybeOffsetsError(Optional.of(pendingError))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(ListOffsetsRequest.MAX_TIMESTAMP)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.OFFSET_NOT_AVAILABLE.code, partitionResponse.errorCode())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchOffsetSpecificTimestampClassicRemoteHitBeyondLastFetchableOffsetFallsBackToDiskless(): Unit = {
    // Specific timestamp: classic delegates to an async remote-storage lookup with a
    // lastFetchableOffset clamp but no pending maybeOffsetsError. The remote returns a hit
    // beyond the clamp, which translates to "no match" — and the wrapper must then fall back to
    // diskless instead of returning the clamped offset. The classic remote future is already
    // complete at routing time, so the diskless fallback batches into the per-request job
    // rather than creating a fresh one.
    val disklessSuccess = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(456L, 200L, Optional.of[Integer](1))))
    // Classic remote returns a hit at offset 100, but lastFetchableOffset is 50 → clamped.
    val classicRemoteHit = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(123L, 100L, Optional.of[Integer](2))))

    val batchJobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(batchJobMock.mustHandle(any())).thenReturn(true)
    when(batchJobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessSuccess))
    when(batchJobMock.newCancelHandle(any())).thenAnswer(_ => new CompletableFuture[Void]())
    doNothing().when(batchJobMock).start()

    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(batchJobMock)
    }
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)

    val replicaManager = try {
      spy(createReplicaManager(List(disklessTopicPartition.topic()), disklessManagedReplicasEnabled = true))
    } finally {
      fetchOffsetHandlerCtor.close()
    }

    try {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
      .thenReturn(100L)
    // The classic lookup is stubbed; the router still reads the end of the local log, which reaches the seal.
    givenLocalLogEndingAt(replicaManager, disklessTopicPartition, 100L)

    val classicRemoteTaskFuture =
      CompletableFuture.completedFuture[OffsetResultHolder.FileRecordsOrError](classicRemoteHit)
    val classicRemoteHolder = new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
      new CompletableFuture[Void](), classicRemoteTaskFuture)

    val resultHolder = new OffsetResultHolder(
      Optional.empty[FileRecords.TimestampAndOffset](),
      Optional.of(classicRemoteHolder))
    resultHolder.lastFetchableOffset(Optional.of(50L))
    doReturn(resultHolder).when(replicaManager).fetchOffsetForTimestamp(
      ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), anyLong(), any(), any(), anyBoolean())

    val topics = Seq(new ListOffsetsTopic()
      .setName(disklessTopicPartition.topic())
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(disklessTopicPartition.partition())
        .setTimestamp(123L)
        .setCurrentLeaderEpoch(0))))

    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    val callback: Consumer[util.Collection[ListOffsetsTopicResponse]] = (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r

    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      ListOffsetsRequest.CONSUMER_REPLICA_ID, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code),
      callback)

    assertNotNull(responseTopics)
    val partitionResponse = responseTopics.asScala.head.partitions().get(0)
    assertEquals(Errors.NONE.code, partitionResponse.errorCode())
    // The diskless fallback's hit must be surfaced (offset 200 / timestamp 456), not the
    // clamped classic remote hit (offset 100 / timestamp 123).
    assertEquals(200L, partitionResponse.offset())
    assertEquals(456L, partitionResponse.timestamp())
    verify(batchJobMock).add(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()), any())
    verify(batchJobMock).start()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testConsolidationFetcherManagerConstructedWhenRemoteStorageConsolidationEnabled(): Unit = {
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val replicaManager = createReplicaManager(
        List(disklessTopicPartition.topic()),
        disklessRemoteStorageConsolidationEnabled = true,
      )
      try {
        assertEquals(1, consolidationCtor.constructed().size())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testConsolidatedDisklessLogPrunerNotConstructedWhenRemoteStorageConsolidationDisabled(): Unit = {
    val prunerCtor = mockConstruction(classOf[ConsolidatedDisklessLogPruner])
    try {
      val replicaManager = createReplicaManager(List(disklessTopicPartition.topic()))
      try {
        assertEquals(0, prunerCtor.constructed().size())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      prunerCtor.close()
    }
  }

  @Test
  def testConsolidatedDisklessLogPrunerConstructedWhenRemoteStorageConsolidationEnabled(): Unit = {
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    val prunerCtor = mockConstruction(classOf[ConsolidatedDisklessLogPruner])
    try {
      val replicaManager = createReplicaManager(
        List(disklessTopicPartition.topic()),
        disklessRemoteStorageConsolidationEnabled = true,
      )
      try {
        assertEquals(1, prunerCtor.constructed().size())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      prunerCtor.close()
      consolidationCtor.close()
    }
  }

  @Test
  def testConsolidationFetcherManagerWiredOnConsolidatingDisklessBecomeLeader(): Unit = {
    val consolidatingTopic = disklessTopicPartition.topic()
    val tp = disklessTopicPartition.topicPartition()

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        List(consolidatingTopic),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(consolidatingTopic),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
        val oneReplica = Seq[Integer](1).asJava
        val delta = createLeaderDelta(
          disklessTopicPartition.topicId,
          tp,
          1,
          oneReplica,
          oneReplica,
        )
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        verify(mockCfm, atLeastOnce()).shutdownIdleFetcherThreads()
        verify(mockCfm).removeFetcherForPartitions(Set(tp))
        verify(mockCfm).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(disklessTopicPartition.topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 0,
            initOffset = 0
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
        verify(consolidationCtor.constructed().get(0)).shutdown()
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testConsolidationFetcherManagerWiredWhenBornDisklessLaterEnablesRemoteStorage(): Unit = {
    // A born-diskless topic has no local Partition until it becomes consolidating. The controller
    // co-commits a leader-epoch bump with remote.storage.enable=true so applyDelta re-enters
    // become-leader and arms the consolidation fetcher.
    val topic = disklessTopicPartition.topic()
    val tp = disklessTopicPartition.topicPartition()

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        List(topic),
        disklessRemoteStorageConsolidationEnabled = true,
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
        val oneReplica = Seq[Integer](1).asJava
        val firstDelta = createLeaderDelta(
          disklessTopicPartition.topicId,
          tp,
          1,
          oneReplica,
          oneReplica,
          leaderEpoch = 0,
        )
        replicaManager.applyDelta(firstDelta, imageFromTopics(firstDelta.apply()))
        verify(mockCfm, never()).addFetcherForPartitions(any())

        when(replicaManager.inklessMetadataView().isConsolidatingDisklessTopic(topic)).thenReturn(true)
        when(replicaManager.inklessMetadataView().isRemoteStorageEnabled(topic)).thenReturn(true)

        val bumpDelta = new TopicsDelta(firstDelta.apply())
        bumpDelta.replay(new PartitionChangeRecord()
          .setTopicId(disklessTopicPartition.topicId)
          .setPartitionId(tp.partition)
          .setLeader(1))
        val localChanges = bumpDelta.localChanges(1)
        assertTrue(localChanges.leaders.containsKey(tp),
          "same-leader epoch bump must appear in localChanges.leaders")
        assertTrue(localChanges.electedLeaders.containsKey(tp),
          "same-leader epoch bump must appear in localChanges.electedLeaders")
        assertEquals(1, localChanges.leaders.get(tp).partition.leaderEpoch)
        replicaManager.applyDelta(bumpDelta, imageFromTopics(bumpDelta.apply()))

        verify(mockCfm).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(disklessTopicPartition.topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 1,
            initOffset = 0
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
        verify(consolidationCtor.constructed().get(0)).shutdown()
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testConsolidationFetcherManagerWiredOnConsolidatingDisklessBecomeFollower(): Unit = {
    val consolidatingTopic = disklessTopicPartition.topic()
    val tp = disklessTopicPartition.topicPartition()

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        List(consolidatingTopic),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(consolidatingTopic),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
        val delta = createFollowerDelta(
          disklessTopicPartition.topicId,
          tp,
          followerId = 1,
          leaderId = 2,
        )
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        verify(mockCfm, atLeastOnce()).shutdownIdleFetcherThreads()
        verify(mockCfm).removeFetcherForPartitions(Set(tp))
        verify(mockCfm).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(disklessTopicPartition.topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 0,
            initOffset = 0
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
        verify(consolidationCtor.constructed().get(0)).shutdown()
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaCreatesPartitionForDisklessTopicWithLocalLogOnLeader(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val replicaManager = createReplicaManager(List(topicName))
    try {
      // Pre-create a local log to simulate a post-restart scenario where the log
      // was loaded from disk but no Partition object exists yet.
      replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      assertTrue(replicaManager.logManager.getLog(tp).isPresent)

      // No partition should exist before applying the delta.
      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

      // Apply a delta that makes this broker the leader.
      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      delta.replay(new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      )
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      // Partition should now exist, be online, sealed, and be the leader.
      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
      val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(onlinePartition.isLeader, "Partition should be leader")
      assertTrue(onlinePartition.isSealed, "Partition should be sealed")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFirstDeltaAsPendingLeaderOfConsolidatingTopicSealsAndRegisters(): Unit = {
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      assertFirstDeltaAsPendingLeaderSealsAndRegisters(consolidating = true,
        verifyNoConsolidationFetcher = () =>
          verify(consolidationCtor.constructed().get(0), never()).addFetcherForPartitions(any()))
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testFirstDeltaAsPendingLeaderOfNonConsolidatingTopicSealsAndRegisters(): Unit = {
    assertFirstDeltaAsPendingLeaderSealsAndRegisters(consolidating = false, verifyNoConsolidationFetcher = () => ())
  }

  // A broker that restarts while the switch is pending has its local log on disk but no Partition. If its
  // first image makes it the leader, it must drive the switch without waiting for another leader epoch.
  private def assertFirstDeltaAsPendingLeaderSealsAndRegisters(consolidating: Boolean,
                                                               verifyNoConsolidationFetcher: () => Unit): Unit = {
    val topicName = disklessTopicPartition.topic()
    val topicId = disklessTopicPartition.topicId
    val tp = disklessTopicPartition.topicPartition()
    val brokerId = 1
    val restartLeaderEpoch = 1
    val producerId = 137L
    val producerEpoch: Short = 5

    val mockIdlm = mock(classOf[InitDisklessLogManager])
    val replicaManager = createReplicaManager(
      List(topicName),
      disklessRemoteStorageConsolidationEnabled = consolidating,
      consolidatingDisklessTopics = if (consolidating) Set(topicName) else Set.empty,
      initDisklessLogManager = Some(mockIdlm)
    )
    try {
      // The previous leader epoch left a transaction open in the local log.
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      log.appendAsFollower(MemoryRecords.withTransactionalRecords(0L, Compression.NONE, producerId, producerEpoch, 0, 0,
        new SimpleRecord("k1".getBytes, "v1".getBytes), new SimpleRecord("k2".getBytes, "v2".getBytes)), 0)
      assertTrue(log.hasOngoingTransaction(producerId, producerEpoch))
      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val partitionRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(restartLeaderEpoch)
        .setPartitionEpoch(0)
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
      delta.replay(partitionRecord)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Online[Partition]])
      val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(partition.isLeader)
      assertTrue(partition.isSealed)
      verify(mockIdlm, times(1)).registerPartition(ArgumentMatchers.same(partition), ArgumentMatchers.eq(topicId))
      verifyNoConsolidationFetcher()

      // The restarted leader aborts the open transaction in its own leader epoch.
      val localLog = partition.localLogOrException
      assertFalse(localLog.hasOngoingTransaction(producerId, producerEpoch))
      val lastBatch = localLog.logSegments().asScala.flatMap(_.log().batches().asScala).last
      assertTrue(lastBatch.isControlBatch)
      assertEquals(restartLeaderEpoch, lastBatch.partitionLeaderEpoch())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFirstDeltaAsPendingLeaderOfConsolidatingTopicWithoutLocalLogSkipsThePartition(): Unit = {
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      assertFirstDeltaAsPendingLeaderWithoutLocalLogSkipsThePartition(consolidating = true,
        verifyNoConsolidationFetcher = () =>
          verify(consolidationCtor.constructed().get(0), never()).addFetcherForPartitions(any()))
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testFirstDeltaAsPendingLeaderOfNonConsolidatingTopicWithoutLocalLogSkipsThePartition(): Unit = {
    assertFirstDeltaAsPendingLeaderWithoutLocalLogSkipsThePartition(consolidating = false,
      verifyNoConsolidationFetcher = () => ())
  }

  // A leader without a local log, such as after a disk replacement, has an empty log once makeLeader creates
  // one. Registering it would propose a seal of 0 and drop the classic prefix that the followers hold.
  private def assertFirstDeltaAsPendingLeaderWithoutLocalLogSkipsThePartition(consolidating: Boolean,
                                                                             verifyNoConsolidationFetcher: () => Unit): Unit = {
    val topicName = disklessTopicPartition.topic()
    val topicId = disklessTopicPartition.topicId
    val tp = disklessTopicPartition.topicPartition()
    val brokerId = 1

    val mockIdlm = mock(classOf[InitDisklessLogManager])
    val replicaManager = createReplicaManager(
      List(topicName),
      disklessRemoteStorageConsolidationEnabled = consolidating,
      consolidatingDisklessTopics = if (consolidating) Set(topicName) else Set.empty,
      initDisklessLogManager = Some(mockIdlm)
    )
    try {
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val partitionRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(1)
        .setPartitionEpoch(0)
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
      delta.replay(partitionRecord)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertTrue(replicaManager.logManager.getLog(tp).isEmpty, "The leader must not create an empty log")
      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))
      verify(mockIdlm, never()).registerPartition(any(classOf[Partition]), any(classOf[Uuid]))
      verifyNoConsolidationFetcher()
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaAdvancesHwmToSealOffsetForSealedLeaderWithStaleCheckpoint(): Unit = {
    // After restart, makeLeader reloads HW from the on-disk checkpoint file.
    // If the checkpoint is stale (e.g. unclean shutdown, or checkpoint interval
    // hadn't fired since HW advanced), HW will be below the seal offset.
    // Since the partition is sealed, no produces or follower fetches can ever
    // advance HW naturally — consumers cannot read classic data below the seal.
    // applyDelta must detect this and restore HW to the seal offset.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val replicaManager = spy(createReplicaManager(List(topicName)))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)

      // Mark the partition as fully switched with classicToDisklessStartOffset = 10.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      // Apply a delta that makes this broker the leader (post-restart path).
      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val partitionRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(10L))
      delta.replay(partitionRecord)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
      val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(onlinePartition.isLeader, "Partition should be leader")
      assertTrue(onlinePartition.isSealed, "Partition should be sealed")
      // HW must have been advanced to the seal offset.
      assertEquals(10L, onlinePartition.localLogOrException.highWatermark,
        "High watermark should be advanced to the seal offset")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotAdvanceHwmForSealedLeaderWithCurrentCheckpoint(): Unit = {
    // Post-restart with a fresh checkpoint (HW == seal): no advancement needed.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val replicaManager = spy(createReplicaManager(List(topicName)))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 10L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val partitionRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(10L))
      delta.replay(partitionRecord)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val partition = replicaManager.getPartition(tp)
      val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
      // HW should remain at 10 (unchanged, since it's already at the seal).
      assertEquals(10L, onlinePartition.localLogOrException.highWatermark,
        "High watermark should remain at seal offset when already caught up")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaSkipsPartitionForConsolidatingDisklessTopicWithLocalLogOnLeader(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        assertTrue(replicaManager.logManager.getLog(tp).isPresent)

        assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        delta.replay(new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
          .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
          .setLeader(brokerId)
          .setLeaderEpoch(0)
          .setPartitionEpoch(0)
        )
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        // No sealed partition should be created for a consolidating diskless topic,
        // even though a local log exists.
        val partition = replicaManager.getPartition(tp)
        assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
        val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
        assertTrue(onlinePartition.isLeader, "Partition should be leader")
        assertFalse(onlinePartition.isSealed, "Partition should NOT be sealed")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaSkipsPartitionForConsolidatingDisklessTopicWithLocalLogOnFollower(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        assertTrue(replicaManager.logManager.getLog(tp).isPresent)

        assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        delta.replay(new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, leaderId))
          .setIsr(util.Arrays.asList(brokerId, leaderId))
          .setLeader(leaderId)
          .setLeaderEpoch(0)
          .setPartitionEpoch(0)
        )
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        // No sealed partition should be created for a consolidating diskless topic on a follower,
        // even though a local log exists.
        val partition = replicaManager.getPartition(tp)
        assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
        val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
        assertFalse(onlinePartition.isLeader, "Partition should be follower")
        assertFalse(onlinePartition.isSealed, "Partition should NOT be sealed")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaCreatesPartitionForDisklessTopicWithLocalLogOnFollower(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val replicaManager = createReplicaManager(List(topicName))
    try {
      replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      assertTrue(replicaManager.logManager.getLog(tp).isPresent)

      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

      // Apply a delta that makes this broker a follower.
      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      delta.replay(new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, leaderId))
        .setIsr(util.Arrays.asList(brokerId, leaderId))
        .setLeader(leaderId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      )
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
      val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
      assertFalse(onlinePartition.isLeader, "Partition should be follower")
      assertTrue(onlinePartition.isSealed, "Partition should be sealed")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Build a follower delta where `brokerId` is a follower of `leaderId` for the given topic.
  @Test
  def testApplyDeltaRegistersPendingSwitchLeaderWithoutExistingPartition(): Unit = {
    // A leader that loads a pending switch with no Partition yet, such as after a restart, must
    // seal and register, or nothing proposes the seal offset until the next leader epoch.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val mockIdlm = mock(classOf[InitDisklessLogManager])
    val replicaManager = spy(createReplicaManager(List(topicName), initDisklessLogManager = Some(mockIdlm)))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 10L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val partitionRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(
          PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
      delta.replay(partitionRecord)
      assertTrue(replicaManager.onlinePartition(tp).isEmpty, "The partition must not exist before the delta")
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val onlinePartition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(onlinePartition.isLeader, "Partition should be leader")
      assertTrue(onlinePartition.isSealed, "Partition should be sealed")
      verify(mockIdlm).registerPartition(ArgumentMatchers.eq(onlinePartition), ArgumentMatchers.eq(topicId))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  private def disklessFollowerDelta(
    topicName: String,
    topicId: Uuid,
    brokerId: Int,
    leaderId: Int,
    classicToDisklessStartOffset: Long = PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
    disklessLeaderEpoch: Int = PartitionRegistration.NO_DISKLESS_LEADER_EPOCH,
    followerInIsr: Boolean = true,
    classicPrefixInRemoteStorage: Boolean = false,
    leaderEpoch: Int = 0
  ): TopicsDelta = {
    val delta = new TopicsDelta(TopicsImage.EMPTY)
    delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
    val partitionRecord = new PartitionRecord()
      .setPartitionId(0)
      .setTopicId(topicId)
      .setReplicas(util.Arrays.asList(brokerId, leaderId))
      .setIsr(if (followerInIsr) util.Arrays.asList(brokerId, leaderId) else util.Arrays.asList(leaderId))
      .setLeader(leaderId)
      .setLeaderEpoch(leaderEpoch)
      .setPartitionEpoch(0)
    if (classicToDisklessStartOffset != PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET) {
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(classicToDisklessStartOffset))
    }
    if (classicPrefixInRemoteStorage) {
      partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
    }
    if (disklessLeaderEpoch != PartitionRegistration.NO_DISKLESS_LEADER_EPOCH) {
      partitionRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch))
    }
    delta.replay(partitionRecord)
    delta
  }

  private def promoteFollowerToLeaderDelta(topicsImage: TopicsImage,
                                           topicId: Uuid,
                                           partitionId: Int,
                                           brokerId: Int): TopicsDelta = {
    val delta = new TopicsDelta(topicsImage)
    delta.replay(new PartitionChangeRecord()
      .setTopicId(topicId)
      .setPartitionId(partitionId)
      .setLeader(brokerId))
    delta
  }

  // Stage a follower partition with a chosen LEO and HW so the next `applyDelta` sees
  // exactly that state — used to simulate a post-restart broker whose local log lags
  // the diskless seal offset.
  private def populateLocalLogAtLeoAndCheckpointedHwm(
      replicaManager: ReplicaManager, tp: TopicPartition,
      log: UnifiedLog, leo: Long, hw: Long): Unit = {
    if (leo > 0) {
      // Append records via the follower path with `partitionLeaderEpoch == 0`. This sets
      // `log.logEndOffset == leo` and, because the batch carries an explicit leader epoch,
      // populates the leader-epoch cache so `log.latestEpoch.isPresent` — which is what
      // makes the catch-up fetcher's `initialFetchOffset` resolve to LEO.
      val simpleRecords = (0L until leo).map(i => new SimpleRecord(s"msg-$i".getBytes)).toArray
      val records = MemoryRecords.withRecords(Compression.NONE, 0, simpleRecords: _*)
      log.appendAsFollower(records, 0)
    }
    // Write the HW into the on-disk checkpoint file. The next `applyDelta` will call
    // `Partition.createLog`, which overwrites the in-memory HW with the checkpointed
    // value (defaulting to 0 when no entry exists), so any HW we want the test to start
    // from has to live on disk before applyDelta runs.
    val checkpoint = replicaManager.highWatermarkCheckpoints(log.parentDir)
    checkpoint.write(util.Collections.singletonMap(tp, java.lang.Long.valueOf(hw)))
    // Keep the in-memory HW in sync for any reads that happen before `applyDelta`
    // re-loads it from the checkpoint.
    log.maybeUpdateHighWatermark(hw)
  }

  private def populateConsolidatedLocalLogAndCheckpointedHwm(replicaManager: ReplicaManager,
                                                             tp: TopicPartition,
                                                             log: UnifiedLog,
                                                             seal: Long,
                                                             leo: Long,
                                                             disklessLeaderEpoch: Int,
                                                             hw: Long,
                                                             rollAtSeal: Boolean = false): Unit = {
    if (seal > 0) {
      val classicRecords = (0L until seal).map(i => new SimpleRecord(s"classic-$i".getBytes))
      log.appendAsFollower(TestUtils.records(classicRecords, baseOffset = 0L, partitionLeaderEpoch = 0), 0)
      if (rollAtSeal) log.roll()
    }
    if (leo > seal) {
      val disklessRecords = (seal until leo).map(i => new SimpleRecord(s"diskless-$i".getBytes))
      log.appendAsFollower(TestUtils.records(disklessRecords, baseOffset = seal, partitionLeaderEpoch = disklessLeaderEpoch), disklessLeaderEpoch)
    }

    val checkpoint = replicaManager.highWatermarkCheckpoints(log.parentDir)
    checkpoint.write(util.Collections.singletonMap(tp, java.lang.Long.valueOf(hw)))
    log.maybeUpdateHighWatermark(hw)
  }

  @Test
  def testApplyDeltaAdvancesHwmToSealForDisklessFollowerAtSealWithLaggingHwm(): Unit = {
    // The fetch response that carries the high watermark at the seal can arrive after the follower
    // applies the seal's leader epoch, and the fetcher drops it. The leader's fetch session then
    // never resends the sealed partition. The committed seal proves the prefix is committed, so the
    // follower takes the high watermark from metadata instead of waiting for a response.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      // Pre-create the local log with LEO=10, HW=5 — the broker's classic HW lags the seal point.
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)

      // Mark the partition as fully switched with classicToDisklessStartOffset = 10.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      // Apply the follower delta.
      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(10L, replicaManager.localLogOrException(tp).highWatermark,
        "A follower at the seal must advance its stale high watermark to the committed seal")

      // Phase 1 still schedules one fetch at the seal on a new leader epoch, so the leader records
      // the follower's fetch state and keeps it in the ISR.
      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 10L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaAdvancesHwmToSealWhenSealIsCommittedInSeparateDeltaWithSameLeaderEpoch(): Unit = {
    // The seal commit can arrive as its own metadata delta that keeps the leader epoch. The follower
    // already runs its fetcher from the pending phase, so the restore must not depend on a new
    // leader epoch or on scheduling a catch-up fetch.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = 5L)

      // The switch is pending: the leader froze its log, and the controller hasn't committed the seal.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      val pendingDelta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId,
        classicToDisklessStartOffset = PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      val pendingImage = imageFromTopics(pendingDelta.apply())
      replicaManager.applyDelta(pendingDelta, pendingImage)
      assertEquals(5L, replicaManager.localLogOrException(tp).highWatermark,
        "A pending switch has no committed seal to restore the high watermark from")

      clearInvocations(mockFetcherManager)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      // The controller commits the seal without a leader change, so the leader epoch stays 0.
      val sealDelta = new TopicsDelta(pendingImage.topics())
      val sealRecord = new PartitionChangeRecord()
        .setTopicId(topicId)
        .setPartitionId(tp.partition)
      sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
      sealDelta.replay(sealRecord)
      val localChanges = sealDelta.localChanges(brokerId)
      assertTrue(localChanges.followers.containsKey(tp), "The seal delta must reach the follower path")
      assertEquals(0, localChanges.followers.get(tp).partition.leaderEpoch)
      replicaManager.applyDelta(sealDelta, imageFromTopics(sealDelta.apply()))

      assertEquals(sealOffset, replicaManager.localLogOrException(tp).highWatermark,
        "A follower at the seal must advance its stale high watermark when the seal arrives in its own delta")
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaKeepsHwmForDisklessFollowerBelowSeal(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      // LEO=7 is below the seal at 10: the follower still misses part of the prefix, so the committed
      // seal proves nothing about the records it doesn't hold yet.
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 7L, hw = 5L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(5L, replicaManager.localLogOrException(tp).highWatermark,
        "A follower below the seal must keep its high watermark until it replicates the prefix")

      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 7L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaKeepsHwmForPhaseTwoFollowerAtSealAndSchedulesCatchUpFetch(): Unit = {
    // In phase 2 the controller adds every live replica to the ISR without checking its log, so ISR
    // membership proves nothing about the records below the seal. The replica keeps its high
    // watermark and the catch-up fetch reconciles its log against the leader.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId,
        classicToDisklessStartOffset = 10L, classicPrefixInRemoteStorage = true)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(5L, replicaManager.localLogOrException(tp).highWatermark,
        "A phase 2 follower must keep its high watermark until a fetch validates its log")
      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 10L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaKeepsHwmForDisklessFollowerAtSealOutOfIsr(): Unit = {
    // A replica outside the ISR may hold a divergent tail from an older leader epoch, so its log
    // end offset alone doesn't prove that it holds the committed prefix.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId, followerInIsr = false)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(5L, replicaManager.localLogOrException(tp).highWatermark,
        "A follower outside the ISR must keep its high watermark until a fetch validates its log")
      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 10L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotStartCatchUpFetcherWhenDisklessFollowerHwmAtSealOffset(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      // Local log is already caught up to the seal point: LEO=HW=10, seal=10.
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 10L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

      // In phase 1 of the classic-to-diskless switch, a new leader epoch schedules one fetch at the
      // seal. Phase 2 has no such fetch.
      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId,
        classicToDisklessStartOffset = 10L, classicPrefixInRemoteStorage = true)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      // Nothing to catch up — no fetcher should be added for this partition.
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaStartsCatchUpFetcherWhenDisklessFollowerAtSealButOutOfIsr(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(
        replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val delta = disklessFollowerDelta(
        topicName, topicId, brokerId, leaderId, followerInIsr = false)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = sealOffset
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaRestoresStaleHwmWhenSwitchedFollowerBecomesLeader(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager]))
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = 5L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val followerDelta = disklessFollowerDelta(
        topicName,
        topicId,
        brokerId,
        leaderId,
        classicToDisklessStartOffset = sealOffset
      )
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      assertFalse(replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition.isLeader)
      assertEquals(sealOffset, replicaManager.localLogOrException(tp).highWatermark,
        "A follower at the seal advances its stale high watermark when it applies the committed seal")
      // Stage a stale high watermark again so the promotion exercises the leader-side restore on its own.
      log.updateHighWatermark(5L)
      assertEquals(5L, replicaManager.localLogOrException(tp).highWatermark)

      val leaderDelta = promoteFollowerToLeaderDelta(
        followerImage.topics(),
        topicId,
        tp.partition(),
        brokerId
      )
      replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

      val promotedPartition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(promotedPartition.isLeader)
      assertTrue(promotedPartition.isSealed)
      assertEquals(sealOffset, promotedPartition.localLogOrException.highWatermark,
        "Promoted switched leader must restore stale HW to the committed seal")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  private case class PromotedSwitchedFollower(
    replicaManager: ReplicaManager,
    initDisklessLogManager: InitDisklessLogManager,
    tp: TopicPartition,
    topicId: Uuid,
    brokerId: Int,
    log: UnifiedLog,
    segmentsBeforePromotion: Int,
    leaderImage: MetadataImage
  )

  // Promotes a failover candidate during switch phase 1 to leader, then runs `check`. The follower seals its log
  // with `leoAtSeal` records, which rolls the active segment. It then replicates the rest of the classic prefix
  // into the new active segment, so the tail `[leoAtSeal, sealOffset)` sits in an unrolled segment.
  private def withPromotedSwitchedFollower(sealOffset: Long, leoAtSeal: Long, classicPrefixInRemoteStorage: Boolean)(
    check: PromotedSwitchedFollower => Unit
  ): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val initDisklessLogManager = mock(classOf[InitDisklessLogManager])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(initDisklessLogManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = leoAtSeal, hw = leoAtSeal)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val followerDelta = disklessFollowerDelta(
        topicName,
        topicId,
        brokerId,
        leaderId,
        classicToDisklessStartOffset = sealOffset,
        classicPrefixInRemoteStorage = classicPrefixInRemoteStorage
      )
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      if (sealOffset > leoAtSeal) {
        val tail = (leoAtSeal until sealOffset).map(i => new SimpleRecord(s"tail-$i".getBytes))
        log.appendAsFollower(TestUtils.records(tail, baseOffset = leoAtSeal, partitionLeaderEpoch = 0), 0)
      }
      assertEquals(sealOffset, log.logEndOffset)
      val segmentsBeforePromotion = log.numberOfSegments

      val leaderDelta = promoteFollowerToLeaderDelta(followerImage.topics(), topicId, tp.partition(), brokerId)
      val leaderImage = imageFromTopics(leaderDelta.apply())
      replicaManager.applyDelta(leaderDelta, leaderImage)
      assertTrue(replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition.isLeader)

      check(PromotedSwitchedFollower(
        replicaManager, initDisklessLogManager, tp, topicId, brokerId, log, segmentsBeforePromotion, leaderImage))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaRollsSwitchedFollowerTailWhenItBecomesLeader(): Unit = {
    val sealOffset = 10L
    withPromotedSwitchedFollower(sealOffset, leoAtSeal = 5L, classicPrefixInRemoteStorage = false) { leader =>
      // The roll closes the tail segment so the remote log manager can copy the whole prefix.
      // It moves no offsets.
      val log = leader.log
      assertEquals(leader.segmentsBeforePromotion + 1, log.numberOfSegments)
      assertEquals(sealOffset, log.activeSegment().baseOffset())
      assertEquals(0, log.activeSegment().size())
      assertEquals(sealOffset, log.logEndOffset)
      assertEquals(0L, log.logStartOffset)
    }
  }

  @Test
  def testApplyDeltaDoesNotRollNewLeaderWhenClassicPrefixIsInRemoteStorage(): Unit = {
    val leoAtSeal = 5L
    withPromotedSwitchedFollower(sealOffset = 10L, leoAtSeal, classicPrefixInRemoteStorage = true) { leader =>
      // Phase 2: the prefix is already in remote storage, so the leader has nothing to unblock.
      assertEquals(leader.segmentsBeforePromotion, leader.log.numberOfSegments)
      assertEquals(leoAtSeal, leader.log.activeSegment().baseOffset())
    }
  }

  @Test
  def testApplyDeltaDoesNotRollNewLeaderWithEmptyActiveSegment(): Unit = {
    val sealOffset = 10L
    // The follower already had the whole prefix when it sealed, so sealing rolled it and the active segment is empty.
    withPromotedSwitchedFollower(sealOffset, leoAtSeal = sealOffset, classicPrefixInRemoteStorage = false) { leader =>
      // Rolling an empty segment would leave a stray empty segment behind on every leader change.
      assertEquals(leader.segmentsBeforePromotion, leader.log.numberOfSegments)
      assertEquals(sealOffset, leader.log.activeSegment().baseOffset())
      assertEquals(0, leader.log.activeSegment().size())
    }
  }

  @Test
  def testApplyDeltaRollsConsolidatedLeaderWhoseActiveSegmentHoldsTheClassicTail(): Unit = {
    val sealOffset = 10L
    val leo = 13L
    applyDeltaToConsolidatedLeaderAboveTheSeal(sealOffset, leo, rollAtSeal = false) { (log, segmentsBefore) =>
      // Consolidation appended the diskless suffix to the segment that holds the classic tail, so the roll closes both.
      assertEquals(segmentsBefore + 1, log.numberOfSegments)
      assertEquals(leo, log.activeSegment().baseOffset())
      assertEquals(0, log.activeSegment().size())
    }
  }

  @Test
  def testApplyDeltaDoesNotRollConsolidatedLeaderWhoseActiveSegmentStartsAtTheSeal(): Unit = {
    val sealOffset = 10L
    val leo = 13L
    applyDeltaToConsolidatedLeaderAboveTheSeal(sealOffset, leo, rollAtSeal = true) { (log, segmentsBefore) =>
      // The classic prefix is in closed segments, and the active segment holds only diskless records.
      assertEquals(segmentsBefore, log.numberOfSegments)
      assertEquals(sealOffset, log.activeSegment().baseOffset())
    }
  }

  // Makes this broker the phase 1 leader of a consolidating partition whose log holds the classic prefix
  // `[0, sealOffset)` and a diskless suffix `[sealOffset, leo)`. Both share the active segment unless
  // `rollAtSeal` closes the prefix first. `check` receives the log and its segment count before the delta.
  private def applyDeltaToConsolidatedLeaderAboveTheSeal(sealOffset: Long, leo: Long, rollAtSeal: Boolean)(
    check: (UnifiedLog, Int) => Unit
  ): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val disklessLeaderEpoch = 5

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset, rollAtSeal = rollAtSeal)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
        val segmentsBefore = log.numberOfSegments

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, otherReplica))
          .setIsr(util.Arrays.asList(brokerId, otherReplica))
          .setLeader(brokerId)
          .setLeaderEpoch(disklessLeaderEpoch + 1)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch))
        delta.replay(partitionRecord)

        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        assertTrue(replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition.isLeader)
        assertEquals(leo, log.logEndOffset)
        check(log, segmentsBefore)
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaFencesConsolidatingLeaderBelowSealInPhaseOne(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L
    val localLeo = 5L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = spy(createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      ))
      try {
        val pendingImage = applyPendingSwitchDelta(replicaManager, topicName, topicId, tp, brokerId, otherReplica, localLeo)
        val log = replicaManager.localLogOrException(tp)
        // The pending leader seals when it creates the partition, and the seal rolls the active segment.
        assertTrue(replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition.isSealed)
        assertEquals(0, log.activeSegment().size())
        val segmentsBefore = log.numberOfSegments

        commitSealDelta(replicaManager, pendingImage, topicId, tp, brokerId, sealOffset)

        // Nothing rebuilds the prefix in phase 1 of the classic-to-diskless switch, so the broker fences
        // the leader as on a topic that doesn't consolidate. The leader takes the classic switch branch,
        // where seal() is a no-op for a sealed partition, so the fence doesn't roll another segment.
        val partition = replicaManager.getPartition(tp)
        assertTrue(partition.isInstanceOf[HostedPartition.Offline[Partition]],
          s"Consolidating leader below the seal must be fenced in phase 1, but was $partition")
        assertEquals(localLeo, log.logEndOffset)
        assertEquals(segmentsBefore, log.numberOfSegments)
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaDropsLeaderLocalClassicPrefixOnClassicPrefixFlagCommit(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = spy(createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      ))
      try {
        val pendingImage = applyPendingSwitchDelta(replicaManager, topicName, topicId, tp, brokerId, otherReplica,
          localLeo = sealOffset)
        val sealImage = commitSealDelta(replicaManager, pendingImage, topicId, tp, brokerId, sealOffset)
        val log = replicaManager.localLogOrException(tp)
        assertEquals(0L, log.localLogStartOffset, "Phase 1 keeps the local classic prefix")
        log.updateHighestOffsetInRemoteStorage(sealOffset - 1)

        commitClassicPrefixFlagDelta(replicaManager, sealImage, topicId, tp, leaderId = brokerId)

        // The remote tier keeps serving the prefix, so the log start offset and the leader epoch
        // cache stay.
        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Online[Partition]])
        assertEquals(sealOffset, log.localLogStartOffset)
        assertEquals(0L, log.logStartOffset)
        assertEquals(sealOffset, log.logEndOffset)
        assertEquals(0L, log.leaderEpochCache().epochEntries().get(0).startOffset)
        assertFalse(replicaManager.isClassicPrefixDeletionDeferred(tp))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // A tiered read of a segment that this broker's remote log metadata doesn't list answers
  // OFFSET_OUT_OF_RANGE, so the replica keeps the segment local until its metadata catches up.
  @Test
  def testApplyDeltaDefersClassicPrefixDeletionUntilRemoteLogMetadataCoversIt(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = spy(createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      ))
      try {
        val pendingImage = applyPendingSwitchDelta(replicaManager, topicName, topicId, tp, brokerId, otherReplica,
          localLeo = sealOffset)
        val sealImage = commitSealDelta(replicaManager, pendingImage, topicId, tp, brokerId, sealOffset)
        val log = replicaManager.localLogOrException(tp)
        log.updateHighestOffsetInRemoteStorage(sealOffset - 2)

        commitClassicPrefixFlagDelta(replicaManager, sealImage, topicId, tp, leaderId = brokerId)

        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Online[Partition]])
        assertTrue(log.localLogStartOffset < sealOffset, "The uncovered tail of the prefix stays local")
        assertTrue(replicaManager.isClassicPrefixDeletionDeferred(tp))
        assertEquals(sealOffset, log.activeSegment().baseOffset(),
          "The roll keeps later appends out of the segments that hold the prefix")

        replicaManager.retryDeferredClassicPrefixDeletions()
        assertTrue(replicaManager.isClassicPrefixDeletionDeferred(tp))

        log.updateHighestOffsetInRemoteStorage(sealOffset - 1)
        replicaManager.retryDeferredClassicPrefixDeletions()

        assertEquals(sealOffset, log.localLogStartOffset)
        assertEquals(0L, log.logStartOffset)
        assertFalse(replicaManager.isClassicPrefixDeletionDeferred(tp))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // This replica led epoch 1, wrote [7, 20), and uploaded the records up to 19 before an unclean election made
  // the leader of epoch 2 seal the partition at 10. If the broker was down when the controller committed the seal,
  // the replica still holds [10, 20) when it leads in phase 2. Otherwise, it truncated to the seal and kept the
  // remote progress. The replica is recreated if the classic prefix ends in epoch 2, if it holds classic records
  // past the seal, or if its remote progress isn't below its log end offset. The new log has no remote progress,
  // so the WAL pruner doesn't delete the diskless records from 10 on before consolidation uploads them. A replica
  // that holds the committed history up to the seal keeps its log, and the pruner only completes the cross-tier
  // start handoff at the seal.
  @ParameterizedTest(name = "testSwitchedLeaderInPhaseTwoDropsRemoteProgressPastTheSeal with lastClassicLeaderEpoch: {0}, logEndOffset: {1}, highestOffsetInRemoteStorage: {2}")
  @CsvSource(Array("2, 20, 19", "1, 20, 19", "1, 10, 19", "1, 10, 9"))
  def testSwitchedLeaderInPhaseTwoDropsRemoteProgressPastTheSeal(lastClassicLeaderEpoch: Int,
                                                                 logEndOffset: Long,
                                                                 highestOffsetInRemoteStorage: Long): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val followerId = 2
    val leaderEpoch = 5
    val sealOffset = 10L
    val classicTailStart = 7L
    val recreated = lastClassicLeaderEpoch != 1 || logEndOffset > sealOffset || highestOffsetInRemoteStorage >= logEndOffset

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      )
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        val classicRecords = (0 until classicTailStart.toInt).map(i => new SimpleRecord(s"classic-$i".getBytes))
        log.appendAsFollower(TestUtils.records(classicRecords, partitionLeaderEpoch = 0), 0)
        val classicTail = (classicTailStart.toInt until logEndOffset.toInt).map(i => new SimpleRecord(s"tail-$i".getBytes))
        log.appendAsFollower(TestUtils.records(classicTail, baseOffset = classicTailStart, partitionLeaderEpoch = 1), 1)
        log.updateHighestOffsetInRemoteStorage(highestOffsetInRemoteStorage)
        replicaManager.highWatermarkCheckpoints(log.parentDir).write(util.Map.of(tp, java.lang.Long.valueOf(sealOffset)))
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
        when(replicaManager.inklessMetadataView().getConsolidatingDisklessTopicPartitions)
          .thenReturn(util.Set.of(new TopicIdPartition(topicId, tp)))

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(tp.partition)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, followerId))
          .setIsr(util.Arrays.asList(brokerId, followerId))
          .setLeader(brokerId)
          .setLeaderEpoch(leaderEpoch)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(lastClassicLeaderEpoch))
        delta.replay(partitionRecord)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        val currentLog = replicaManager.logManager.getLog(tp).get
        if (recreated) {
          assertNotSame(log, currentLog)
          assertTrue(log.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
        } else {
          assertSame(log, currentLog)
        }
        assertEquals(if (recreated) 0L else sealOffset, currentLog.logEndOffset)
        assertEquals(if (recreated) -1L else sealOffset - 1, currentLog.highestOffsetInRemoteStorage)

        val controlPlane = mock(classOf[ControlPlane])
        new ConsolidatedDisklessLogPruner(replicaManager, replicaManager.inklessMetadataView(), controlPlane, 100,
          mock(classOf[ConsolidatedDisklessLogPrunerMetrics])).run()
        if (recreated) {
          verify(controlPlane, never()).pruneDisklessLogs(any(), anyInt())
        } else {
          verify(controlPlane).pruneDisklessLogs(
            util.List.of(new PruneDisklessLogsRequest(new TopicIdPartition(topicId, tp), sealOffset - 1)), 100)
        }
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // The classic prefix ends in epoch 2, and epochs 3 and 4 ended without committed records. Remote storage also
  // holds a segment at seal - 1 from epoch 3, uploaded by a leader that an unclean election replaced. The first
  // tiered fetch of a rebuild looks up the last classic record by the recorded epoch, not by that segment.
  @Test
  def testTierStateMachineLooksUpLastClassicSegmentByRecordedEpoch(): Unit = {
    val tp = new TopicPartition("switched-consolidating-topic", 0)
    val sealOffset = 100L
    val disklessLeaderEpoch = 5
    val lastClassicLeaderEpoch = 2
    val discardedEpoch = 3

    val tip = new TopicIdPartition(Uuid.randomUuid(), tp)
    def segment(startOffset: Long, endOffset: Long, epochs: util.Map[Integer, java.lang.Long]) = new RemoteLogSegmentMetadata(
      new RemoteLogSegmentId(tip, Uuid.randomUuid()), startOffset, endOffset, -1L, 0, 0L, 1024, Optional.empty(),
      RemoteLogSegmentState.COPY_SEGMENT_FINISHED, epochs)
    val lastClassicSegment = segment(0L, sealOffset - 1, util.Map.of(0, 0L, lastClassicLeaderEpoch, 60L))
    val discardedSegment = segment(50L, sealOffset + 19, util.Map.of(discardedEpoch, 50L))
    val rlm = mock(classOf[RemoteLogManager])
    when(rlm.isPartitionReady(tp)).thenReturn(true)
    when(rlm.fetchRemoteLogSegmentMetadata(tp, lastClassicLeaderEpoch, sealOffset - 1))
      .thenReturn(Optional.of(lastClassicSegment))
    when(rlm.fetchRemoteLogSegmentMetadata(tp, discardedEpoch, sealOffset - 1))
      .thenReturn(Optional.of(discardedSegment))
    val log = mock(classOf[UnifiedLog])
    when(log.remoteLogEnabled()).thenReturn(true)
    val replicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats(true))
    when(replicaManager.topicIdPartition(tp)).thenReturn(tip)
    when(replicaManager.localLogOrException(tp)).thenReturn(log)
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.classicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.disklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
    when(replicaManager.lastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
    // The test stops at the first step after the remote segment lookup.
    val lookupSucceeded = new IllegalStateException("remote segment found")
    when(replicaManager.getPartitionOrException(tp)).thenThrow(lookupSucceeded)

    val fetchOffsetHandler = mock(classOf[FetchOffsetHandler])
    val job = mock(classOf[FetchOffsetHandler.Job])
    when(fetchOffsetHandler.createJob()).thenReturn(job)
    when(job.mustHandle(tp.topic)).thenReturn(true)
    val endPoint = new DisklessLeaderEndPoint(
      new BrokerEndPoint(-1, "diskless", -1),
      mock(classOf[FetchHandler]),
      fetchOffsetHandler,
      replicaManager,
      KafkaConfig.fromProps(TestUtils.createBrokerConfig(1)),
      QuotaFactory.UNBOUNDED_QUOTA,
      () => MetadataVersion.LATEST_PRODUCTION,
      () => 1L
    )

    val tierStateMachine = new TierStateMachine(endPoint, replicaManager, false)
    val thrown = assertThrows(classOf[IllegalStateException], () =>
      tierStateMachine.start(tp, Optional.empty(), disklessLeaderEpoch, new OffsetAndEpoch(sealOffset, disklessLeaderEpoch), 0L))
    assertSame(lookupSucceeded, thrown)
    verify(rlm).fetchRemoteLogSegmentMetadata(tp, lastClassicLeaderEpoch, sealOffset - 1)
    verify(rlm, never()).fetchRemoteLogSegmentMetadata(tp, discardedEpoch, sealOffset - 1)
  }

  // The segment that covers seal - 1 in the recorded epoch can also hold records past the seal that an
  // unclean election discarded, in the same epoch or in a later one. Restoring the whole segment would skip
  // the diskless records up to its end, so the rebuild stops at the seal.
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testTierStateMachineStopsAtSealForSegmentCrossingIt(mixedEpochs: Boolean): Unit = {
    val tp = new TopicPartition("switched-consolidating-topic", 0)
    val sealOffset = 100L
    val disklessLeaderEpoch = 5
    val lastClassicLeaderEpoch = 2
    val discardedEpoch = 3

    val lastClassicEpochEntry = new EpochEntry(lastClassicLeaderEpoch, 50L)
    val epochEntries =
      if (mixedEpochs) Seq(lastClassicEpochEntry, new EpochEntry(discardedEpoch, sealOffset))
      else Seq(lastClassicEpochEntry)
    val segmentEpochs = new util.HashMap[Integer, java.lang.Long]()
    epochEntries.foreach(entry => segmentEpochs.put(entry.epoch, entry.startOffset))
    val tip = new TopicIdPartition(Uuid.randomUuid(), tp)
    val crossingSegment = new RemoteLogSegmentMetadata(
      new RemoteLogSegmentId(tip, Uuid.randomUuid()), 50L, sealOffset + 19, -1L, 0, 0L, 1024, Optional.empty(),
      RemoteLogSegmentState.COPY_SEGMENT_FINISHED, segmentEpochs)
    val epochCheckpoint = (Seq("0", epochEntries.size.toString) ++ epochEntries.map(entry => s"${entry.epoch} ${entry.startOffset}"))
      .mkString("", "\n", "\n")
    val rsm = mock(classOf[RemoteStorageManager])
    when(rsm.fetchIndex(crossingSegment, RemoteStorageManager.IndexType.LEADER_EPOCH))
      .thenReturn(new ByteArrayInputStream(epochCheckpoint.getBytes(StandardCharsets.UTF_8)))
    when(rsm.fetchIndex(crossingSegment, RemoteStorageManager.IndexType.PRODUCER_SNAPSHOT))
      .thenReturn(new ByteArrayInputStream(Array.emptyByteArray))
    val rlm = mock(classOf[RemoteLogManager])
    when(rlm.isPartitionReady(tp)).thenReturn(true)
    when(rlm.storageManager()).thenReturn(rsm)
    when(rlm.fetchRemoteLogSegmentMetadata(tp, lastClassicLeaderEpoch, sealOffset - 1))
      .thenReturn(Optional.of(crossingSegment))
    val epochCache = mock(classOf[LeaderEpochFileCache])
    val log = mock(classOf[UnifiedLog])
    when(log.remoteLogEnabled()).thenReturn(true)
    when(log.leaderEpochCache).thenReturn(epochCache)
    when(log.producerStateManager).thenReturn(mock(classOf[ProducerStateManager]))
    when(log.dir).thenReturn(TestUtils.tempDir())
    val partition = mock(classOf[Partition])
    val replicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats(true))
    when(replicaManager.topicIdPartition(tp)).thenReturn(tip)
    when(replicaManager.localLogOrException(tp)).thenReturn(log)
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.classicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.disklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
    when(replicaManager.lastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
    when(replicaManager.getPartitionOrException(tp)).thenReturn(partition)

    val fetchOffsetHandler = mock(classOf[FetchOffsetHandler])
    val job = mock(classOf[FetchOffsetHandler.Job])
    when(fetchOffsetHandler.createJob()).thenReturn(job)
    when(job.mustHandle(tp.topic)).thenReturn(true)
    when(job.add(any(), any())).thenReturn(CompletableFuture.completedFuture(new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, 200L, Optional.of[Integer](disklessLeaderEpoch))))))
    val endPoint = new DisklessLeaderEndPoint(
      new BrokerEndPoint(-1, "diskless", -1),
      mock(classOf[FetchHandler]),
      fetchOffsetHandler,
      replicaManager,
      KafkaConfig.fromProps(TestUtils.createBrokerConfig(1)),
      QuotaFactory.UNBOUNDED_QUOTA,
      () => MetadataVersion.LATEST_PRODUCTION,
      () => 1L
    )

    val fetchState = new TierStateMachine(endPoint, replicaManager, false)
      .start(tp, Optional.empty(), disklessLeaderEpoch, new OffsetAndEpoch(sealOffset, disklessLeaderEpoch), 0L)

    assertEquals(sealOffset, fetchState.fetchOffset)
    verify(partition).truncateFullyAndStartAt(sealOffset, false, Optional.of[java.lang.Long](0L))
    verify(log).maybeIncrementLocalLogStartOffset(ArgumentMatchers.eq(sealOffset), any())
    verify(epochCache).assign(util.List.of(lastClassicEpochEntry))
    verify(rsm, never()).fetchIndex(any(), ArgumentMatchers.eq(RemoteStorageManager.IndexType.PRODUCER_SNAPSHOT))
  }

  // In phase 2, a classic leader or the current log of a log directory move can still hold local classic segments
  // below the seal. The segment that holds the record before that local log start can come from a leader epoch that
  // an unclean election discarded: epoch 1 wrote [80, 120) and uploaded [0, 119], and epoch 2 replaced it from 80. The
  // rebuild looks up seal - 1 in the recorded epoch instead, and that segment can also cross the seal.
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testTierStateMachineLooksUpRecordedEpochForSourceWithLocalClassicPrefix(crossing: Boolean): Unit = {
    val tp = new TopicPartition("switched-consolidating-topic", 0)
    val sealOffset = 100L
    val sourceLocalLogStartOffset = 50L
    val currentLeaderEpoch = 4
    val lastClassicLeaderEpoch = 2
    val discardedEpochs = Seq(new EpochEntry(0, 0L), new EpochEntry(1, 80L))
    val committedEpochs = Seq(new EpochEntry(0, 0L), new EpochEntry(lastClassicLeaderEpoch, 80L))
    val lastClassicSegmentEpochs =
      if (crossing) committedEpochs :+ new EpochEntry(currentLeaderEpoch - 1, sealOffset)
      else committedEpochs
    val tip = new TopicIdPartition(Uuid.randomUuid(), tp)
    def segment(startOffset: Long, endOffset: Long, epochs: Seq[EpochEntry]) = {
      val segmentEpochs = new util.HashMap[Integer, java.lang.Long]()
      epochs.foreach(entry => segmentEpochs.put(entry.epoch, math.max(entry.startOffset, startOffset)))
      new RemoteLogSegmentMetadata(new RemoteLogSegmentId(tip, Uuid.randomUuid()), startOffset, endOffset, -1L, 0, 0L,
        1024, Optional.empty(), RemoteLogSegmentState.COPY_SEGMENT_FINISHED, segmentEpochs)
    }
    def epochCheckpoint(epochs: Seq[EpochEntry]) = new ByteArrayInputStream(
      (Seq("0", epochs.size.toString) ++ epochs.map(entry => s"${entry.epoch} ${entry.startOffset}"))
        .mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
    val discardedSegment = segment(0L, sealOffset + 19, discardedEpochs)
    val lastClassicSegment = segment(sourceLocalLogStartOffset, if (crossing) sealOffset + 19 else sealOffset - 1,
      lastClassicSegmentEpochs)
    val rsm = mock(classOf[RemoteStorageManager])
    when(rsm.fetchIndex(discardedSegment, RemoteStorageManager.IndexType.LEADER_EPOCH))
      .thenReturn(epochCheckpoint(discardedEpochs))
    when(rsm.fetchIndex(lastClassicSegment, RemoteStorageManager.IndexType.LEADER_EPOCH))
      .thenReturn(epochCheckpoint(lastClassicSegmentEpochs))
    when(rsm.fetchIndex(any(), ArgumentMatchers.eq(RemoteStorageManager.IndexType.PRODUCER_SNAPSHOT)))
      .thenAnswer(_ => new ByteArrayInputStream(Array.emptyByteArray))
    val rlm = mock(classOf[RemoteLogManager])
    when(rlm.isPartitionReady(tp)).thenReturn(true)
    when(rlm.storageManager()).thenReturn(rsm)
    when(rlm.fetchRemoteLogSegmentMetadata(tp, 0, sourceLocalLogStartOffset - 1))
      .thenReturn(Optional.of(discardedSegment))
    when(rlm.fetchRemoteLogSegmentMetadata(tp, lastClassicLeaderEpoch, sealOffset - 1))
      .thenReturn(Optional.of(lastClassicSegment))
    val epochCache = mock(classOf[LeaderEpochFileCache])
    val log = mock(classOf[UnifiedLog])
    when(log.remoteLogEnabled()).thenReturn(true)
    when(log.leaderEpochCache).thenReturn(epochCache)
    when(log.producerStateManager).thenReturn(mock(classOf[ProducerStateManager]))
    when(log.dir).thenReturn(TestUtils.tempDir())
    val partition = mock(classOf[Partition])
    val replicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats(true))
    when(replicaManager.localLogOrException(tp)).thenReturn(log)
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.classicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.lastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
    when(replicaManager.getPartitionOrException(tp)).thenReturn(partition)
    val source = mock(classOf[LeaderEndPoint])
    when(source.fetchLatestOffset(tp, currentLeaderEpoch)).thenReturn(new OffsetAndEpoch(150L, currentLeaderEpoch))

    val fetchState = new TierStateMachine(source, replicaManager, false).start(tp, Optional.empty(),
      currentLeaderEpoch, new OffsetAndEpoch(sourceLocalLogStartOffset, 0), 0L)

    assertEquals(sealOffset, fetchState.fetchOffset)
    verify(rlm, never()).fetchRemoteLogSegmentMetadata(tp, 0, sourceLocalLogStartOffset - 1)
    verify(partition).truncateFullyAndStartAt(sealOffset, false, Optional.of[java.lang.Long](0L))
    verify(log).maybeIncrementLocalLogStartOffset(ArgumentMatchers.eq(sealOffset), any())
    verify(epochCache).assign(util.List.of(committedEpochs.toSeq: _*))
    verify(rsm, if (crossing) never() else times(1))
      .fetchIndex(lastClassicSegment, RemoteStorageManager.IndexType.PRODUCER_SNAPSHOT)
  }

  // Local retention moved the local log start of a phase 2 leader past the seal. A follower below the seal rebuilds
  // from the consolidated segment that ends before that offset. The leader answers OffsetsForLeaderEpoch for the
  // epoch before the diskless leader epoch with the diskless end offset, and no remote segment holds that epoch.
  @Test
  def testTierStateMachineRebuildsFromSourceWhoseLocalLogStartsPastTheSeal(): Unit = {
    val tp = new TopicPartition("switched-consolidating-topic", 0)
    val sealOffset = 100L
    val sourceLocalLogStartOffset = 250L
    val disklessLeaderEpoch = 5
    val lastClassicLeaderEpoch = 2
    val epochs = Seq(new EpochEntry(0, 0L), new EpochEntry(lastClassicLeaderEpoch, 80L),
      new EpochEntry(disklessLeaderEpoch, sealOffset))
    val tip = new TopicIdPartition(Uuid.randomUuid(), tp)
    val consolidatedSegment = new RemoteLogSegmentMetadata(new RemoteLogSegmentId(tip, Uuid.randomUuid()), 180L,
      sourceLocalLogStartOffset - 1, -1L, 0, 0L, 1024, Optional.empty(), RemoteLogSegmentState.COPY_SEGMENT_FINISHED,
      util.Map.of[Integer, java.lang.Long](disklessLeaderEpoch, 180L))
    val rsm = mock(classOf[RemoteStorageManager])
    when(rsm.fetchIndex(consolidatedSegment, RemoteStorageManager.IndexType.LEADER_EPOCH))
      .thenReturn(new ByteArrayInputStream(
        (Seq("0", epochs.size.toString) ++ epochs.map(entry => s"${entry.epoch} ${entry.startOffset}"))
          .mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8)))
    when(rsm.fetchIndex(consolidatedSegment, RemoteStorageManager.IndexType.PRODUCER_SNAPSHOT))
      .thenReturn(new ByteArrayInputStream(Array.emptyByteArray))
    val rlm = mock(classOf[RemoteLogManager])
    when(rlm.isPartitionReady(tp)).thenReturn(true)
    when(rlm.storageManager()).thenReturn(rsm)
    when(rlm.fetchRemoteLogSegmentMetadata(tp, disklessLeaderEpoch, sourceLocalLogStartOffset - 1))
      .thenReturn(Optional.of(consolidatedSegment))
    val epochCache = mock(classOf[LeaderEpochFileCache])
    val log = mock(classOf[UnifiedLog])
    when(log.remoteLogEnabled()).thenReturn(true)
    when(log.leaderEpochCache).thenReturn(epochCache)
    when(log.producerStateManager).thenReturn(mock(classOf[ProducerStateManager]))
    when(log.dir).thenReturn(TestUtils.tempDir())
    val partition = mock(classOf[Partition])
    val replicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats(true))
    when(replicaManager.localLogOrException(tp)).thenReturn(log)
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.classicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.lastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
    when(replicaManager.getPartitionOrException(tp)).thenReturn(partition)
    val source = mock(classOf[LeaderEndPoint])
    when(source.fetchLatestOffset(tp, disklessLeaderEpoch)).thenReturn(new OffsetAndEpoch(400L, disklessLeaderEpoch))
    // The answer of `ReplicaManager.lastOffsetForLeaderEpoch` on a phase 2 leader: the requested epoch and the
    // diskless end offset.
    when(source.fetchEpochEndOffsets(any())).thenReturn(util.Map.of(tp, new EpochEndOffset()
      .setPartition(tp.partition)
      .setErrorCode(Errors.NONE.code)
      .setLeaderEpoch(disklessLeaderEpoch - 1)
      .setEndOffset(400L)))

    val fetchState = new TierStateMachine(source, replicaManager, false).start(tp, Optional.empty(),
      disklessLeaderEpoch, new OffsetAndEpoch(sourceLocalLogStartOffset, disklessLeaderEpoch), 0L)

    assertEquals(sourceLocalLogStartOffset, fetchState.fetchOffset)
    verify(rlm, never()).fetchRemoteLogSegmentMetadata(tp, disklessLeaderEpoch - 1, sourceLocalLogStartOffset - 1)
    verify(partition).truncateFullyAndStartAt(sourceLocalLogStartOffset, false, Optional.of[java.lang.Long](0L))
    verify(log).maybeIncrementLocalLogStartOffset(ArgumentMatchers.eq(sourceLocalLogStartOffset), any())
    verify(epochCache).assign(util.List.of(epochs.toSeq: _*))
  }

  // The classic fetcher thread deletes the prefix when it evicts a partition. If it took
  // replicaStateChangeLock through markPartitionOffline, it would deadlock with applyDelta, which
  // holds that lock while it shuts down idle fetcher threads.
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testDropLocalClassicPrefixReportsStorageErrorWithoutTakingPartitionOffline(rawIoError: Boolean): Unit = {
    val logDirFailureChannel = new LogDirFailureChannel(2)
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic()),
      logDirFailureChannel = Some(logDirFailureChannel)))
    try {
      val tp = disklessTopicPartition.topicPartition()
      val seal = 100L
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(seal)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
      val logDir = "/failed-log-dir"
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.localLogStartOffset).thenReturn(0L)
      when(mockLog.logEndOffset).thenReturn(200L)
      when(mockLog.remoteLogEnabled()).thenReturn(true)
      when(mockLog.config).thenReturn(createLogConfig(remoteLogStorageEnable = true))
      when(mockLog.parentDir).thenReturn(logDir)
      val error = if (rawIoError) new IOException("disk failure") else new KafkaStorageException("disk failure")
      when(mockLog.forceDeleteLocalSegmentsBelow(seal)).thenThrow(error)
      val mockPartition = mock(classOf[Partition])
      when(mockPartition.topicPartition).thenReturn(tp)
      when(mockPartition.log).thenReturn(Some(mockLog))
      doReturn(Some(mockPartition)).when(replicaManager).onlinePartition(tp)

      replicaManager.maybeDropLocalClassicPrefix(Set(tp))

      verify(replicaManager, never()).markPartitionOffline(any())
      // UnifiedLog reports the log directory itself before it throws KafkaStorageException.
      assertEquals(rawIoError, logDirFailureChannel.hasOfflineLogDir(logDir))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testSwitchedConsolidatingFollowerAtSealHandsOffToConsolidationOnClassicPrefixFlagCommit(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val followerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)

        // Phase 1 of the classic-to-diskless switch: the follower is at the seal and in the ISR, but the
        // classic prefix isn't in remote storage yet.
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)
        val sealDelta = new TopicsDelta(TopicsImage.EMPTY)
        sealDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val sealRecord = new PartitionRecord()
          .setPartitionId(tp.partition)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(followerId, leaderId))
          .setIsr(util.Arrays.asList(followerId, leaderId))
          .setLeader(leaderId)
          .setLeaderEpoch(0)
          .setPartitionEpoch(0)
        sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        sealDelta.replay(sealRecord)
        val sealImage = imageFromTopics(sealDelta.apply())
        replicaManager.applyDelta(sealDelta, sealImage)

        // Nothing consolidates in phase 1, so the follower behaves like a switched partition that
        // doesn't consolidate: it's at the seal and in the ISR, so it only schedules one classic fetch at
        // the seal for the new leader epoch.
        val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
        verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
          currentLeaderEpoch = 0,
          initOffset = sealOffset
        )))
        verify(mockCfm, never()).addFetcherForPartitions(any())
        assertEquals(0L, log.localLogStartOffset)

        clearInvocations(mockFetcherManager)
        log.updateHighestOffsetInRemoteStorage(sealOffset - 1)
        commitClassicPrefixFlagDelta(replicaManager, sealImage, topicId, tp, leaderId)

        // Phase 2: the follower drops its local prefix, leaves the classic fetcher, and consolidates
        // from the seal.
        assertEquals(sealOffset, log.localLogStartOffset)
        assertEquals(0L, log.logStartOffset)
        verify(mockFetcherManager).removeFetcherForPartitions(Set(tp))
        verify(mockCfm).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 1,
            initOffset = sealOffset
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // A follower at the seal and outside the ISR fetches from the leader to rejoin the ISR. In phase 1 of the
  // classic-to-diskless switch nothing consolidates, so that fetch stays on the classic fetcher.
  @Test
  def testSwitchedConsolidatingFollowerAtSealOutsideIsrStaysOnClassicFetcherInPhaseOne(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val followerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)

        val delta = disklessFollowerDelta(topicName, topicId, followerId, leaderId,
          classicToDisklessStartOffset = sealOffset, followerInIsr = false)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
        verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
          currentLeaderEpoch = 0,
          initOffset = sealOffset
        )))
        verify(mockCfm, never()).addFetcherForPartitions(any())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // This replica led epoch 1 and wrote [7, 10), and a log directory move copied its log into a future log. If the
  // classic prefix ends in epoch 0, an unclean election discarded that tail. The replica keeps both logs only if the
  // current log ends below the seal in the recorded epoch, and the future log ends in the epoch that the current log
  // has at the same offset. A partial copy that ends in epoch 0 matches. So does a partial copy that ends at or below
  // the start of the current log, for which the current log has no epoch. Otherwise, the replica deletes both logs,
  // cancels its remote log tasks without stopping the remote log metadata subscription, and leads from an empty log.
  @ParameterizedTest(name = "testSwitchedLeaderInPhaseTwoRecreatesReplicaWithoutCommittedHistory with lastClassicLeaderEpoch: {0}, futureLogEndOffset: {1}, futureTailEpoch: {2}, logStartOffset: {3}")
  @CsvSource(Array("0, 10, 1, 0", "1, 10, 1, 0", "1, 7, 1, 0", "1, 10, 0, 0", "1, 7, 1, 7", "1, 7, 1, 8"))
  def testSwitchedLeaderInPhaseTwoRecreatesReplicaWithoutCommittedHistory(lastClassicLeaderEpoch: Int,
                                                                          futureLogEndOffset: Long,
                                                                          futureTailEpoch: Int,
                                                                          logStartOffset: Long): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val followerId = 2
    val leaderEpoch = 5
    val sealOffset = 10L
    val divergentTailStart = 7L
    val recreated = lastClassicLeaderEpoch == 0 || futureTailEpoch == 0

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockAlterLogDirsManager = mock(classOf[ReplicaAlterLogDirsManager])
    when(mockAlterLogDirsManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockRemoteLogManager = mock(classOf[RemoteLogManager])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        mockReplicaAlterLogDirsManager = Some(mockAlterLogDirsManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
        remoteLogManager = Some(mockRemoteLogManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        val futureLogDir = replicaManager.logManager.liveLogDirs.asScala.map(_.getAbsolutePath).find(_ != log.parentDir).get
        replicaManager.logManager.maybeUpdatePreferredLogDir(tp, futureLogDir)
        val futureLog = replicaManager.logManager.getOrCreateLog(tp, true, true, Optional.of(topicId))
        Seq((log, sealOffset, 1), (futureLog, futureLogEndOffset, futureTailEpoch)).foreach {
          case (replicaLog, logEndOffset, tailEpoch) =>
            val classicRecords = (0 until divergentTailStart.toInt).map(i => new SimpleRecord(s"classic-$i".getBytes))
            replicaLog.appendAsFollower(TestUtils.records(classicRecords, partitionLeaderEpoch = 0), 0)
            if (logEndOffset > divergentTailStart) {
              val tail = (divergentTailStart.toInt until logEndOffset.toInt).map(i => new SimpleRecord(s"tail-$i".getBytes))
              replicaLog.appendAsFollower(
                TestUtils.records(tail, baseOffset = divergentTailStart, partitionLeaderEpoch = tailEpoch), tailEpoch)
            }
            replicaManager.highWatermarkCheckpoints(replicaLog.parentDir).write(util.Map.of(tp, java.lang.Long.valueOf(logEndOffset)))
        }
        log.updateHighestOffsetInRemoteStorage(sealOffset - 1)
        if (logStartOffset > 0) {
          log.updateHighWatermark(sealOffset)
          log.maybeIncrementLogStartOffset(logStartOffset, LogStartOffsetIncrementReason.ClientRecordDeletion)
          assertEquals(OptionalInt.empty(), log.leaderEpochCache.epochForOffset(futureLogEndOffset - 1))
        }
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)
        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(tp.partition)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, followerId))
          .setIsr(util.Arrays.asList(brokerId, followerId))
          .setLeader(brokerId)
          .setLeaderEpoch(leaderEpoch)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(lastClassicLeaderEpoch))
        delta.replay(partitionRecord)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        val partition = replicaManager.onlinePartition(tp).get
        assertTrue(partition.isLeader)
        val currentLog = replicaManager.logManager.getLog(tp).get
        assertEquals(Some(currentLog), partition.log)
        verify(mockAlterLogDirsManager, atLeastOnce()).removeFetcherForPartitions(Set(tp))
        if (recreated) {
          assertNotSame(log, currentLog)
          assertTrue(log.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
          assertTrue(futureLog.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
          assertEquals(None, replicaManager.logManager.getLog(tp, true).toScala)
          assertEquals(None, partition.futureLog)
          assertEquals(0L, currentLog.logStartOffset)
          assertEquals(0L, currentLog.logEndOffset)
          assertEquals(0L, currentLog.highWatermark)
          assertEquals(-1L, currentLog.highestOffsetInRemoteStorage)
          assertEquals(util.List.of(new EpochEntry(leaderEpoch, 0L)), currentLog.leaderEpochCache.epochEntries)
          // The classic prefix is only in the remote tier now, so a lookup of a classic timestamp can't fall
          // through to the diskless log at the seal.
          val deferralsBefore = yammerMeterCount(deferredListOffsetsRateMeter)
          val timestampLookup = listOffsetsByTimestamp(replicaManager, tp, timestamp = 0L, currentLeaderEpoch = leaderEpoch)
          assertEquals(Errors.OFFSET_NOT_AVAILABLE.code, timestampLookup.errorCode)
          assertEquals(deferralsBefore + 1L, yammerMeterCount(deferredListOffsetsRateMeter))
          val remoteLogManagerCalls = inOrder(mockRemoteLogManager)
          remoteLogManagerCalls.verify(mockRemoteLogManager).stopPartitions(
            ArgumentMatchers.eq(util.Set.of(new StopPartition(tp, false, false, false))), any())
          remoteLogManagerCalls.verify(mockRemoteLogManager).onLeadershipChange(any(), any(), any())
          verify(mockAlterLogDirsManager, never()).addFetcherForPartitions(any())
          verify(mockCfm).addFetcherForPartitions(Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = leaderEpoch,
            initOffset = 0L
          )))
        } else {
          assertSame(log, currentLog)
          assertEquals(sealOffset, currentLog.logEndOffset)
          assertEquals(sealOffset - 1, currentLog.highestOffsetInRemoteStorage)
          assertEquals(Some(futureLog), replicaManager.logManager.getLog(tp, true).toScala)
          assertEquals(Some(futureLog), partition.futureLog)
          assertEquals(futureLogEndOffset, futureLog.logEndOffset)
          verify(mockRemoteLogManager, never()).stopPartitions(any(), any())
          verify(mockAlterLogDirsManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(brokerId, "localhost", -1),
            currentLeaderEpoch = leaderEpoch,
            initOffset = futureLogEndOffset
          )))
        }
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // A reassignment target of a born-diskless consolidating topic starts with an empty log while the WAL is
  // pruned up to 800. Until consolidation rebuilds the log, a timestamp lookup can't fall through to the first
  // retained diskless batch: that would skip the records in the remote tier below it.
  @ParameterizedTest(name = "testFetchOffsetSpecificTimestampOnConsolidatingReplicaComparesItsLogWithTheWalStart with localLogEndOffset: {0}")
  @CsvSource(Array("0, OFFSET_NOT_AVAILABLE", "900, NONE"))
  def testFetchOffsetSpecificTimestampOnConsolidatingReplicaComparesItsLogWithTheWalStart(localLogEndOffset: Long,
                                                                                         expectedError: Errors): Unit = {
    val controlPlane = walStartControlPlane()
    withConsolidatingReplica(controlPlane) { (replicaManager, log) =>
      if (localLogEndOffset > 0) log.truncateFullyAndStartAt(localLogEndOffset, Optional.empty[java.lang.Long]())
      val deferralsBefore = yammerMeterCount(deferredListOffsetsRateMeter)

      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L)

      assertEquals(expectedError.code, response.errorCode)
      val expectedDeferrals = if (expectedError == Errors.NONE) 0L else 1L
      assertEquals(deferralsBefore + expectedDeferrals, yammerMeterCount(deferredListOffsetsRateMeter))
      if (expectedError == Errors.NONE) assertEquals(1000L, response.offset)
      val tidp = new TopicIdPartition(consolidatingTopicId, consolidatingTp)
      verify(controlPlane).listOffsets(util.List.of(
        new CpListOffsetsRequest(tidp, 11000L),
        new CpListOffsetsRequest(tidp, ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP)))
    }
  }

  // The local log holds offsets 700 to 899 and the WAL is pruned up to 800. A client lookup hides a match at or
  // past the high watermark, so a high watermark of 700 leaves offsets 700 to 799 that neither search answers
  // from. A replica lookup is bounded by the log end offset, and a high watermark past the WAL start leaves no gap.
  @ParameterizedTest(name = "testFetchOffsetSpecificTimestampOnConsolidatingReplicaComparesItsHighWatermarkWithTheWalStart " +
    "with recordTimestamp: {0}, highWatermark: {1}, replicaId: {2}")
  @CsvSource(Array(
    "12000, 700, -1, OFFSET_NOT_AVAILABLE",
    "1, 700, -1, OFFSET_NOT_AVAILABLE",
    "1, 850, -1, NONE",
    "1, 700, 2, NONE"))
  def testFetchOffsetSpecificTimestampOnConsolidatingReplicaComparesItsHighWatermarkWithTheWalStart(recordTimestamp: Long,
                                                                                                   highWatermark: Long,
                                                                                                   replicaId: Int,
                                                                                                   expectedError: Errors): Unit = {
    val controlPlane = walStartControlPlane()
    withConsolidatingReplica(controlPlane) { (replicaManager, log) =>
      log.truncateFullyAndStartAt(700L, Optional.empty[java.lang.Long]())
      log.appendAsFollower(TestUtils.records(
        (700L until 900L).map(i => new SimpleRecord(recordTimestamp, s"record-$i".getBytes)),
        baseOffset = 700L, partitionLeaderEpoch = 0), 0)
      log.updateHighWatermark(highWatermark)
      assertEquals(900L, log.logEndOffset)
      assertEquals(highWatermark, log.highWatermark)
      val deferralsBefore = yammerMeterCount(deferredListOffsetsRateMeter)

      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L, replicaId = replicaId)

      assertEquals(expectedError.code, response.errorCode)
      val expectedDeferrals = if (expectedError == Errors.NONE) 0L else 1L
      assertEquals(deferralsBefore + expectedDeferrals, yammerMeterCount(deferredListOffsetsRateMeter))
      if (expectedError == Errors.NONE) assertEquals(1000L, response.offset)
    }
  }

  // The control plane has no entry for a partition whose switch is pending, so the local log answers. The
  // metadata transformer sends clients to any in-sync replica, so an in-sync follower answers too.
  @ParameterizedTest(name = "testFetchOffsetOnConsolidatingTopicUsesTheLocalLogWhileTheSwitchIsPending " +
    "with timestamp: {0}, inSync: {1}")
  @CsvSource(Array(
    "-1, true, NONE, 8",
    "-2, true, NONE, 3",
    "-1, false, NOT_LEADER_OR_FOLLOWER, -1"))
  def testFetchOffsetOnConsolidatingTopicUsesTheLocalLogWhileTheSwitchIsPending(timestamp: Long,
                                                                               inSync: Boolean,
                                                                               expectedError: Errors,
                                                                               expectedOffset: Long): Unit = {
    val controlPlane = mock(classOf[ControlPlane])
    withConsolidatingReplica(controlPlane) { (replicaManager, log) =>
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(consolidatingTp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(replicaManager.inklessMetadataView().isReplicaInIsr(consolidatingTp, replicaManager.config.brokerId))
        .thenReturn(inSync)
      log.truncateFullyAndStartAt(3L, Optional.empty[java.lang.Long]())
      log.appendAsFollower(TestUtils.records(
        (3L until 10L).map(i => new SimpleRecord(s"record-$i".getBytes)), baseOffset = 3L, partitionLeaderEpoch = 0), 0)
      log.updateHighWatermark(8L)

      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = timestamp)

      assertEquals(expectedError.code, response.errorCode)
      assertEquals(expectedOffset, response.offset)
      verify(controlPlane, never()).listOffsets(any())
    }
  }

  // A tier-state rebuild truncates the local log past the WAL start and clears the leader epoch cache before it
  // restores the cache from remote storage. Until then the remote search has no epoch to start from and reads
  // nothing below the local log start, so the local log doesn't count as reaching the WAL start.
  @Test
  def testFetchOffsetSpecificTimestampOnConsolidatingReplicaWaitsForTheEpochOfTheLogStart(): Unit = {
    val remoteLogManager = mock(classOf[RemoteLogManager])
    // The remote search finds nothing in both phases, so the lookup always falls back to the diskless log.
    when(remoteLogManager.asyncOffsetRead(any(), anyLong(), anyLong(), any(), any())).thenAnswer(_ =>
      new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
        CompletableFuture.completedFuture(null),
        CompletableFuture.completedFuture(new OffsetResultHolder.FileRecordsOrError(Optional.empty(), Optional.empty()))))
    withConsolidatingReplica(walStartControlPlane(), Some(remoteLogManager)) { (replicaManager, log) =>
      log.truncateFullyAndStartAt(900L, Optional.of(java.lang.Long.valueOf(0L)))
      assertTrue(log.remoteLogEnabled())
      assertEquals(0L, log.logStartOffset)
      assertEquals(900L, log.localLogStartOffset)
      assertEquals(OptionalInt.empty(), log.leaderEpochCache.epochForOffset(log.logStartOffset))

      assertEquals(Errors.OFFSET_NOT_AVAILABLE.code,
        listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L).errorCode)

      log.leaderEpochCache.assign(0, 0L)
      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L)

      assertEquals(Errors.NONE.code, response.errorCode)
      assertEquals(1000L, response.offset)
      verify(remoteLogManager, times(2)).asyncOffsetRead(ArgumentMatchers.eq(consolidatingTp), ArgumentMatchers.eq(11000L),
        ArgumentMatchers.eq(0L), any(), any())
    }
  }

  // A tier-state rebuild runs while the remote search reads the log: it truncates the log, which clears the leader
  // epoch cache, and restores the cache before the control plane answers. Both before and after the lookup the
  // log looks searchable up to 900, past the WAL start, but the search read nothing.
  @Test
  def testFetchOffsetSpecificTimestampOnConsolidatingReplicaFailsWhenTheLogTruncatesDuringTheLookup(): Unit = {
    val remoteLogManager = mock(classOf[RemoteLogManager])
    var rebuildDuringSearch = true
    withConsolidatingReplica(walStartControlPlane(), Some(remoteLogManager)) { (replicaManager, log) =>
      def rebuildRemotePrefix(): Unit = {
        log.truncateFullyAndStartAt(900L, Optional.of(java.lang.Long.valueOf(0L)))
        log.leaderEpochCache.assign(0, 0L)
      }
      when(remoteLogManager.asyncOffsetRead(any(), anyLong(), anyLong(), any(), any())).thenAnswer { _ =>
        if (rebuildDuringSearch) rebuildRemotePrefix()
        new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
          CompletableFuture.completedFuture(null),
          CompletableFuture.completedFuture(new OffsetResultHolder.FileRecordsOrError(Optional.empty(), Optional.empty())))
      }
      rebuildRemotePrefix()
      val truncationsBefore = log.truncationCount()

      assertEquals(Errors.OFFSET_NOT_AVAILABLE.code,
        listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L).errorCode)
      assertEquals(truncationsBefore + 1, log.truncationCount())
      assertSame(log, replicaManager.logManager.getLog(consolidatingTp).get)

      rebuildDuringSearch = false
      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L)

      assertEquals(Errors.NONE.code, response.errorCode)
      assertEquals(1000L, response.offset)
    }
  }

  // Retention moves the log start while the remote search is queued. The search keeps the log start it read, and
  // the epoch cache no longer has an epoch for it, so the search reads nothing.
  @Test
  def testFetchOffsetSpecificTimestampOnConsolidatingReplicaFailsWhenTheLogStartMovesDuringTheLookup(): Unit = {
    val remoteLogManager = mock(classOf[RemoteLogManager])
    var retentionDuringSearch = true
    withConsolidatingReplica(walStartControlPlane(), Some(remoteLogManager)) { (replicaManager, log) =>
      when(remoteLogManager.asyncOffsetRead(any(), anyLong(), anyLong(), any(), any())).thenAnswer { invocation =>
        if (retentionDuringSearch) {
          log.maybeIncrementLogStartOffset(100L, LogStartOffsetIncrementReason.SegmentDeletion)
          assertEquals(OptionalInt.empty(), log.leaderEpochCache.epochForOffset(invocation.getArgument[Long](2)))
        }
        new AsyncOffsetReadFutureHolder[OffsetResultHolder.FileRecordsOrError](
          CompletableFuture.completedFuture(null),
          CompletableFuture.completedFuture(new OffsetResultHolder.FileRecordsOrError(Optional.empty(), Optional.empty())))
      }
      log.truncateFullyAndStartAt(900L, Optional.of(java.lang.Long.valueOf(0L)))
      log.leaderEpochCache.assign(0, 0L)

      assertEquals(Errors.OFFSET_NOT_AVAILABLE.code,
        listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L).errorCode)
      assertEquals(100L, log.logStartOffset)

      retentionDuringSearch = false
      val response = listOffsetsByTimestamp(replicaManager, consolidatingTp, timestamp = 11000L)

      assertEquals(Errors.NONE.code, response.errorCode)
      assertEquals(1000L, response.offset)
    }
  }

  private val deferredListOffsetsRateMeter = "ConsolidationDeferredListOffsetsRate"

  private val consolidatingTp = new TopicPartition("consolidating-topic", 0)
  private val consolidatingTopicId = Uuid.randomUuid()

  // Answers a timestamp lookup with offset 1000 and the WAL start lookup with 800.
  private def walStartControlPlane(): ControlPlane = {
    val controlPlane = mock(classOf[ControlPlane])
    when(controlPlane.listOffsets(anyList())).thenAnswer { invocation =>
      invocation.getArgument(0).asInstanceOf[util.List[CpListOffsetsRequest]].asScala.map { request =>
        if (request.timestamp == ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP)
          CpListOffsetsResponse.success(request.topicIdPartition, RecordBatch.NO_TIMESTAMP, 800L)
        else
          CpListOffsetsResponse.success(request.topicIdPartition, 11000L, 1000L)
      }.asJava
    }
    controlPlane
  }

  // Runs `body` on a broker that hosts an empty, non-leader replica of a born-diskless consolidating topic.
  private def withConsolidatingReplica(controlPlane: ControlPlane,
                                       remoteLogManager: Option[RemoteLogManager] = None)
                                      (body: (ReplicaManager, UnifiedLog) => Unit): Unit = {
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(consolidatingTp.topic),
        controlPlane = Some(controlPlane),
        topicIdMapping = Map(consolidatingTp.topic -> consolidatingTopicId),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(consolidatingTp.topic),
        defaultLogConfig = remoteLogManager.map(_ => createLogConfig(remoteLogStorageEnable = true)),
        remoteLogManager = remoteLogManager,
      )
      try {
        val partition = replicaManager.createPartition(consolidatingTp)
        partition.createLogIfNotExists(isNew = true, isFutureReplica = false,
          new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava), Some(consolidatingTopicId))
        body(replicaManager, partition.localLogOrException)
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  private def givenLocalLogEndingAt(replicaManager: ReplicaManager, tp: TopicIdPartition, logEndOffset: Long): Unit =
    replicaManager.logManager.getOrCreateLog(tp.topicPartition, true, false, Optional.of(tp.topicId))
      .truncateFullyAndStartAt(logEndOffset, Optional.empty[java.lang.Long]())

  private def listOffsetsByTimestamp(replicaManager: ReplicaManager,
                                     tp: TopicPartition,
                                     timestamp: Long,
                                     currentLeaderEpoch: Int = ListOffsetsResponse.UNKNOWN_EPOCH,
                                     replicaId: Int = ListOffsetsRequest.CONSUMER_REPLICA_ID): ListOffsetsPartitionResponse = {
    val topics = Seq(new ListOffsetsTopic()
      .setName(tp.topic)
      .setPartitions(util.List.of(new ListOffsetsPartition()
        .setPartitionIndex(tp.partition)
        .setTimestamp(timestamp)
        .setCurrentLeaderEpoch(currentLeaderEpoch))))
    @volatile var responseTopics: util.Collection[ListOffsetsTopicResponse] = null
    replicaManager.fetchOffset(topics, Set.empty, IsolationLevel.READ_UNCOMMITTED,
      replicaId, "client", 0, 7.toShort,
      (e, p) => new ListOffsetsPartitionResponse().setPartitionIndex(p.partitionIndex).setErrorCode(e.code)
        .setOffset(ListOffsetsResponse.UNKNOWN_OFFSET),
      (r: util.Collection[ListOffsetsTopicResponse]) => responseTopics = r)
    waitUntilTrue(() => responseTopics != null, "ListOffsets didn't complete")
    responseTopics.asScala.head.partitions.get(0)
  }

  // This replica and its future log end in epoch 1, but the classic prefix ends in epoch 0. A missing directory
  // fails the deletion of one log. If the current log fails, the deletion never reaches the future log, which
  // would restart the move on a recreated replica. The broker marks the replica offline for this and later leader
  // epochs, and the remote log manager still cancels the copy task that holds the old copy progress.
  @ParameterizedTest(name = "testSwitchedReplicaStaysOfflineWhenItsDeletionFails with failingLog: {0}")
  @ValueSource(strings = Array("current", "future"))
  def testSwitchedReplicaStaysOfflineWhenItsDeletionFails(failingLog: String): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val followerId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockAlterLogDirsManager = mock(classOf[ReplicaAlterLogDirsManager])
    when(mockAlterLogDirsManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockRemoteLogManager = mock(classOf[RemoteLogManager])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        mockReplicaAlterLogDirsManager = Some(mockAlterLogDirsManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
        remoteLogManager = Some(mockRemoteLogManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        val futureLogDir = replicaManager.logManager.liveLogDirs.asScala.map(_.getAbsolutePath).find(_ != log.parentDir).get
        replicaManager.logManager.maybeUpdatePreferredLogDir(tp, futureLogDir)
        val futureLog = replicaManager.logManager.getOrCreateLog(tp, true, true, Optional.of(topicId))
        Seq(log, futureLog).foreach { replicaLog =>
          val records = (0 until sealOffset.toInt).map(i => new SimpleRecord(s"classic-$i".getBytes))
          replicaLog.appendAsFollower(TestUtils.records(records, partitionLeaderEpoch = 1), 1)
          replicaManager.highWatermarkCheckpoints(replicaLog.parentDir).write(util.Map.of(tp, java.lang.Long.valueOf(sealOffset)))
        }
        Utils.delete(if (failingLog == "current") log.dir else futureLog.dir)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(0)
        val leaderDelta = new TopicsDelta(TopicsImage.EMPTY)
        leaderDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(tp.partition)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, followerId))
          .setIsr(util.Arrays.asList(brokerId, followerId))
          .setLeader(brokerId)
          .setLeaderEpoch(5)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(0))
        leaderDelta.replay(partitionRecord)
        val leaderImage = imageFromTopics(leaderDelta.apply())
        replicaManager.applyDelta(leaderDelta, leaderImage)

        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Offline[_]])
        assertEquals(None, replicaManager.logManager.getLog(tp).toScala)
        if (failingLog == "current") {
          assertEquals(Some(futureLog), replicaManager.logManager.getLog(tp, true).toScala)
        } else {
          assertTrue(log.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
          assertEquals(None, replicaManager.logManager.getLog(tp, true).toScala)
        }
        verify(mockRemoteLogManager).stopPartitions(
          ArgumentMatchers.eq(util.Set.of(new StopPartition(tp, false, false, false))), any())

        val followerDelta = new TopicsDelta(leaderImage.topics())
        followerDelta.replay(new PartitionChangeRecord().setPartitionId(tp.partition).setTopicId(topicId)
          .setLeader(followerId))
        replicaManager.applyDelta(followerDelta, imageFromTopics(followerDelta.apply()))

        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Offline[_]])
        assertEquals(None, replicaManager.logManager.getLog(tp).toScala)
        verify(mockAlterLogDirsManager, never()).addFetcherForPartitions(any())
        verify(mockCfm, never()).addFetcherForPartitions(any())
        verify(mockFetcherManager, never()).addFetcherForPartitions(any())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // This replica holds the classic prefix [0, 10) that ends in the recorded epoch 1, and consolidated [10, 15) in
  // the diskless leader epoch 3, uploaded up to 12. It keeps its log on a new leader epoch and resumes
  // consolidation at its log end offset.
  @Test
  def testSwitchedLeaderInPhaseTwoKeepsConsolidatedReplica(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val followerId = 2
    val leaderEpoch = 5
    val disklessLeaderEpoch = 3
    val sealOffset = 10L
    val logEndOffset = 15L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockRemoteLogManager = mock(classOf[RemoteLogManager])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
        remoteLogManager = Some(mockRemoteLogManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        val classicRecords = (0 until sealOffset.toInt).map(i => new SimpleRecord(s"classic-$i".getBytes))
        log.appendAsFollower(TestUtils.records(classicRecords, partitionLeaderEpoch = 1), 1)
        val disklessRecords = (sealOffset.toInt until logEndOffset.toInt).map(i => new SimpleRecord(s"diskless-$i".getBytes))
        log.appendAsFollower(TestUtils.records(disklessRecords, baseOffset = sealOffset,
          partitionLeaderEpoch = disklessLeaderEpoch), disklessLeaderEpoch)
        log.updateHighestOffsetInRemoteStorage(12L)
        replicaManager.highWatermarkCheckpoints(log.parentDir).write(util.Map.of(tp, java.lang.Long.valueOf(logEndOffset)))
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(1)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(tp.partition)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, followerId))
          .setIsr(util.Arrays.asList(brokerId, followerId))
          .setLeader(brokerId)
          .setLeaderEpoch(leaderEpoch)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch))
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
        partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(1))
        delta.replay(partitionRecord)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        assertTrue(replicaManager.onlinePartition(tp).get.isLeader)
        assertSame(log, replicaManager.logManager.getLog(tp).get)
        assertEquals(logEndOffset, log.logEndOffset)
        assertEquals(12L, log.highestOffsetInRemoteStorage)
        verify(mockRemoteLogManager, never()).stopPartitions(any(), any())
        verify(mockCfm).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(-1, "diskless", -1),
          currentLeaderEpoch = leaderEpoch,
          initOffset = logEndOffset
        )))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // In phase 2 of the classic-to-diskless switch, the controller adds every live replica to the ISR without
  // checking its local log. This follower holds [0, 10) in epoch 0 with its high watermark at the seal. If the
  // classic prefix ends in epoch 1, the follower's records diverge from it. The follower deletes its log, recreates
  // it empty, and rebuilds the prefix on the classic fetcher from offset 0.
  @ParameterizedTest(name = "testSwitchedConsolidatingFollowerInPhaseTwoRecreatesReplicaWithoutCommittedHistory with lastClassicLeaderEpoch: {0}")
  @ValueSource(ints = Array(0, 1))
  def testSwitchedConsolidatingFollowerInPhaseTwoRecreatesReplicaWithoutCommittedHistory(lastClassicLeaderEpoch: Int): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val followerId = 1
    val leaderId = 2
    val sealOffset = 10L
    val recreated = lastClassicLeaderEpoch != 0

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockRemoteLogManager = mock(classOf[RemoteLogManager])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        remoteLogManager = Some(mockRemoteLogManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(lastClassicLeaderEpoch)

        val delta = disklessFollowerDelta(topicName, topicId, followerId, leaderId,
          classicToDisklessStartOffset = sealOffset, classicPrefixInRemoteStorage = true)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        val partition = replicaManager.onlinePartition(tp).get
        assertFalse(partition.isLeader)
        val currentLog = replicaManager.logManager.getLog(tp).get
        assertEquals(Some(currentLog), partition.log)
        if (recreated) {
          assertNotSame(log, currentLog)
          assertTrue(log.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
          assertEquals(0L, currentLog.logEndOffset)
          assertEquals(0L, currentLog.highWatermark)
          assertTrue(currentLog.leaderEpochCache.epochEntries.isEmpty)
          val remoteLogManagerCalls = inOrder(mockRemoteLogManager)
          remoteLogManagerCalls.verify(mockRemoteLogManager).stopPartitions(
            ArgumentMatchers.eq(util.Set.of(new StopPartition(tp, false, false, false))), any())
          remoteLogManagerCalls.verify(mockRemoteLogManager).onLeadershipChange(any(), any(), any())
          val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
          verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
            currentLeaderEpoch = 0,
            initOffset = 0L
          )))
          verify(mockCfm, never()).addFetcherForPartitions(any())
        } else {
          assertSame(log, currentLog)
          assertEquals(sealOffset, currentLog.logEndOffset)
          assertEquals(sealOffset, currentLog.highWatermark)
          verify(mockRemoteLogManager, never()).stopPartitions(any(), any())
          verify(mockCfm).addFetcherForPartitions(Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 0,
            initOffset = sealOffset
          )))
        }
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // The replica follows in phase 2 with [0, 10) in epoch 0 and no recorded last classic epoch, so it consolidates at
  // the seal. The epoch is recorded as 1, but an ISR change keeps leader epoch 0. The broker checks a replica only
  // on a new leader epoch, because only then do its fetchers restart. A later delta makes the replica the leader of
  // epoch 1. The broker stops the online partition and its consolidation fetcher, deletes the log, and leads from a
  // new partition with an empty log.
  @Test
  def testOnlineSwitchedReplicaWithoutCommittedHistoryRecreatedOnNewLeaderEpoch(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val mockRemoteLogManager = mock(classOf[RemoteLogManager])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
        remoteLogManager = Some(mockRemoteLogManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

        val followerDelta = disklessFollowerDelta(topicName, topicId, brokerId, otherId,
          classicToDisklessStartOffset = sealOffset, classicPrefixInRemoteStorage = true)
        val followerImage = imageFromTopics(followerDelta.apply())
        replicaManager.applyDelta(followerDelta, followerImage)
        val followerPartition = replicaManager.onlinePartition(tp).get
        assertEquals(Some(log), followerPartition.log)
        verify(mockCfm).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(-1, "diskless", -1),
          currentLeaderEpoch = 0,
          initOffset = sealOffset
        )))
        clearInvocations(mockCfm)

        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(1)
        val isrDelta = new TopicsDelta(followerImage.topics())
        isrDelta.replay(new PartitionChangeRecord().setPartitionId(0).setTopicId(topicId)
          .setIsr(util.Arrays.asList(otherId)))
        val isrImage = imageFromTopics(isrDelta.apply())
        replicaManager.applyDelta(isrDelta, isrImage)
        assertSame(followerPartition, replicaManager.onlinePartition(tp).get)
        assertSame(log, replicaManager.logManager.getLog(tp).get)
        verify(mockCfm, never()).removeFetcherForPartitions(Set(tp))
        verify(mockRemoteLogManager, never()).stopPartitions(any(), any())

        val leaderDelta = new TopicsDelta(isrImage.topics())
        leaderDelta.replay(new PartitionChangeRecord().setPartitionId(0).setTopicId(topicId).setLeader(brokerId)
          .setIsr(util.Arrays.asList(brokerId, otherId)))
        replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

        val leaderPartition = replicaManager.onlinePartition(tp).get
        assertNotSame(followerPartition, leaderPartition)
        assertTrue(leaderPartition.isLeader)
        assertEquals(None, followerPartition.log)
        val currentLog = replicaManager.logManager.getLog(tp).get
        assertNotSame(log, currentLog)
        assertEquals(Some(currentLog), leaderPartition.log)
        assertTrue(log.dir.getName.endsWith(UnifiedLog.DELETE_DIR_SUFFIX))
        assertEquals(0L, currentLog.logEndOffset)
        assertEquals(util.List.of(new EpochEntry(1, 0L)), currentLog.leaderEpochCache.epochEntries)
        verify(mockCfm, atLeastOnce()).removeFetcherForPartitions(Set(tp))
        verify(mockCfm).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(-1, "diskless", -1),
          currentLeaderEpoch = 1,
          initOffset = 0L
        )))
        val remoteLogManagerCalls = inOrder(mockRemoteLogManager)
        remoteLogManagerCalls.verify(mockRemoteLogManager).stopPartitions(
          ArgumentMatchers.eq(util.Set.of(new StopPartition(tp, false, false, false))), any())
        remoteLogManagerCalls.verify(mockRemoteLogManager).onLeadershipChange(any(), any(), any())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // A storage error while become-follower truncates a switched follower takes the partition offline after
  // it was picked for a fetcher. Going offline clears its log, which the fetcher setup reads.
  @Test
  def testApplyDeltaStartsNoFetcherForSwitchedFollowerTakenOfflineInPhaseTwo(): Unit = {
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val followerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        // Classic records past the seal make become-follower truncate the log.
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset + 3, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        val partition = spy(Partition(new TopicIdPartition(topicId, tp), time, replicaManager))
        doThrow(new KafkaStorageException("disk failure")).when(partition).truncateTo(anyLong(), anyBoolean())
        replicaManager.addOnlinePartition(tp, partition)

        val delta = disklessFollowerDelta(topicName, topicId, followerId, leaderId,
          classicToDisklessStartOffset = sealOffset, classicPrefixInRemoteStorage = true)
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Offline[Partition]])
        verify(mockFetcherManager, never()).addFetcherForPartitions(any())
        verify(mockCfm, never()).addFetcherForPartitions(any())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  private def verifyInitOnControlPlane(leader: PromotedSwitchedFollower, seal: Long, classicPrefixInRemoteStorage: Boolean): Unit =
    verify(leader.initDisklessLogManager).initOnControlPlane(
      any(),
      ArgumentMatchers.eq(leader.topicId),
      ArgumentMatchers.eq(leader.tp.topic),
      ArgumentMatchers.eq(seal),
      any(),
      ArgumentMatchers.eq(classicPrefixInRemoteStorage)
    )

  @ParameterizedTest(name = "testApplyDeltaPassesClassicPrefixFlagToInitOnControlPlane with classicPrefixInRemoteStorage: {0}")
  @ValueSource(booleans = Array(true, false))
  def testApplyDeltaPassesClassicPrefixFlagToInitOnControlPlane(classicPrefixInRemoteStorage: Boolean): Unit = {
    val sealOffset = 10L
    withPromotedSwitchedFollower(sealOffset, leoAtSeal = sealOffset, classicPrefixInRemoteStorage) { leader =>
      // The new leader hands the registration's flag to the manager, which decides whether to watch the upload.
      verifyInitOnControlPlane(leader, sealOffset, classicPrefixInRemoteStorage)
    }
  }

  @Test
  def testApplyDeltaReInitsOnControlPlaneWhenAnOperatorLowersTheSeal(): Unit = {
    val sealOffset = 10L
    val loweredSeal = 7L
    withPromotedSwitchedFollower(sealOffset, leoAtSeal = sealOffset, classicPrefixInRemoteStorage = false) { leader =>
      // An operator re-seal writes only the lower seal, so the leader and its epoch stay the same.
      when(leader.replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(leader.tp)).thenReturn(loweredSeal)
      val resealDelta = new TopicsDelta(leader.leaderImage.topics())
      val resealRecord = new PartitionChangeRecord()
        .setTopicId(leader.topicId)
        .setPartitionId(leader.tp.partition())
      resealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(loweredSeal))
      resealDelta.replay(resealRecord)
      assertTrue(resealDelta.localChanges(leader.brokerId).leaders.containsKey(leader.tp))
      leader.replicaManager.applyDelta(resealDelta, imageFromTopics(resealDelta.apply()))

      // The manager hears about the new seal even though this broker didn't just become leader.
      verifyInitOnControlPlane(leader, sealOffset, classicPrefixInRemoteStorage = false)
      verifyInitOnControlPlane(leader, loweredSeal, classicPrefixInRemoteStorage = false)
    }
  }

  @Test
  def testApplyDeltaTruncatesSwitchedFollowerTail(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager]))
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 13L, hw = sealOffset)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val followerDelta = disklessFollowerDelta(
        topicName,
        topicId,
        brokerId,
        leaderId,
        classicToDisklessStartOffset = sealOffset
      )
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)
      assertEquals(sealOffset, replicaManager.localLogOrException(tp).logEndOffset)

      val leaderDelta = promoteFollowerToLeaderDelta(
        followerImage.topics(),
        topicId,
        tp.partition(),
        brokerId
      )
      replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

      val promotedPartition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(promotedPartition.isLeader)
      assertEquals(sealOffset, promotedPartition.localLogOrException.logEndOffset,
        "Promoted switched leader must drop uncommitted classic records at or beyond the seal")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testApplyDeltaRemovesDeletedPartitionFromInitTracking(topicDeleted: Boolean): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    val initDisklessLogManager = mock(classOf[InitDisklessLogManager])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(initDisklessLogManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val followerDelta = disklessFollowerDelta(
        topicName,
        topicId,
        brokerId,
        leaderId,
        classicToDisklessStartOffset = sealOffset
      )
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)
      // The become-follower path also removes the partition, so only the delete counts from here on.
      clearInvocations(initDisklessLogManager)

      val deleteDelta = new TopicsDelta(followerImage.topics())
      if (topicDeleted) {
        deleteDelta.replay(new RemoveTopicRecord().setTopicId(topicId))
      } else {
        // A reassignment that takes the replica away from this broker.
        deleteDelta.replay(new PartitionChangeRecord()
          .setTopicId(topicId)
          .setPartitionId(tp.partition())
          .setReplicas(util.Arrays.asList(leaderId))
          .setIsr(util.Arrays.asList(leaderId)))
      }
      assertTrue(deleteDelta.localChanges(brokerId).deletes.contains(tp))
      replicaManager.applyDelta(deleteDelta, imageFromTopics(deleteDelta.apply()))

      verify(initDisklessLogManager).removePartition(tp)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaPreservesConsolidatedSuffixForSwitchedConsolidatingFollower(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L
    val leo = 13L
    val disklessLeaderEpoch = 5

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)

        val followerDelta = disklessFollowerDelta(
          topicName,
          topicId,
          brokerId,
          leaderId,
          classicToDisklessStartOffset = sealOffset,
          disklessLeaderEpoch = disklessLeaderEpoch
        )
        replicaManager.applyDelta(followerDelta, imageFromTopics(followerDelta.apply()))

        assertEquals(leo, replicaManager.localLogOrException(tp).logEndOffset,
          "Consolidating follower must keep an E_d-stamped diskless suffix above the seal")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaPreservesConsolidatedSuffixForSwitchedConsolidatingLeader(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L
    val leo = 13L
    val disklessLeaderEpoch = 5

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)

        val delta = new TopicsDelta(TopicsImage.EMPTY)
        delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val partitionRecord = new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, otherReplica))
          .setIsr(util.Arrays.asList(brokerId, otherReplica))
          .setLeader(brokerId)
          .setLeaderEpoch(disklessLeaderEpoch + 1)
          .setPartitionEpoch(0)
        partitionRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        partitionRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch))
        delta.replay(partitionRecord)

        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
        assertTrue(partition.isLeader)
        assertEquals(leo, partition.localLogOrException.logEndOffset,
          "Consolidating leader must keep an E_d-stamped diskless suffix above the seal")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaKeepsDisklessLeaderEpochForNewConsolidatingLeader(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L
    val leo = 13L
    val disklessLeaderEpoch = 5

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val replicaManager = createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
      )
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset, rollAtSeal = true)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

        val followerDelta = disklessFollowerDelta(
          topicName,
          topicId,
          brokerId,
          leaderId,
          classicToDisklessStartOffset = sealOffset,
          disklessLeaderEpoch = disklessLeaderEpoch,
          classicPrefixInRemoteStorage = true,
          leaderEpoch = disklessLeaderEpoch
        )
        val followerImage = imageFromTopics(followerDelta.apply())
        replicaManager.applyDelta(followerDelta, followerImage)

        val leaderDelta = promoteFollowerToLeaderDelta(followerImage.topics(), topicId, tp.partition(), brokerId)
        replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

        val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
        assertTrue(partition.isLeader)
        assertEquals(disklessLeaderEpoch + 1, partition.getLeaderEpoch)
        assertEquals(leo, partition.localLogOrException.logEndOffset)
        val consolidatedRecords = (leo until leo + 2).map(i => new SimpleRecord(s"diskless-$i".getBytes))
        partition.appendRecordsToFollowerOrFutureReplica(
          TestUtils.records(consolidatedRecords, baseOffset = leo, partitionLeaderEpoch = disklessLeaderEpoch),
          isFuture = false,
          partition.getLeaderEpoch)

        val leaderEpochCache = partition.localLogOrException.leaderEpochCache
        assertEquals(util.List.of(new EpochEntry(0, 0L), new EpochEntry(disklessLeaderEpoch, sealOffset)),
          leaderEpochCache.epochEntries)
        assertEquals(OptionalInt.of(disklessLeaderEpoch), leaderEpochCache.epochForOffset(sealOffset + 1))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testLastOffsetForLeaderEpochAsksDisklessForCurrentEpochOfNewConsolidatingLeader(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L
    val leo = 13L
    val disklessLeaderEpoch = 5
    val disklessEndOffset = 200L

    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, disklessEndOffset, Optional.of[Integer](disklessLeaderEpoch + 1))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()
    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)
    try {
      val replicaManager = try {
        createReplicaManager(
          List(topicName),
          disklessRemoteStorageConsolidationEnabled = true,
          consolidatingDisklessTopics = Set(topicName),
        )
      } finally {
        fetchOffsetHandlerCtor.close()
      }
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset, rollAtSeal = true)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

        val followerDelta = disklessFollowerDelta(
          topicName,
          topicId,
          brokerId,
          leaderId,
          classicToDisklessStartOffset = sealOffset,
          disklessLeaderEpoch = disklessLeaderEpoch,
          classicPrefixInRemoteStorage = true,
          leaderEpoch = disklessLeaderEpoch
        )
        val followerImage = imageFromTopics(followerDelta.apply())
        replicaManager.applyDelta(followerDelta, followerImage)
        val leaderDelta = promoteFollowerToLeaderDelta(followerImage.topics(), topicId, tp.partition(), brokerId)
        replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

        val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
        val currentLeaderEpoch = disklessLeaderEpoch + 1
        assertEquals(currentLeaderEpoch, partition.getLeaderEpoch)
        assertEquals(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET,
          partition.localLogOrException.leaderEpochCache.endOffsetFor(currentLeaderEpoch, leo).getValue)

        val result = replicaManager.lastOffsetForLeaderEpoch(Seq(
          new OffsetForLeaderTopic()
            .setTopic(topicName)
            .setPartitions(util.List.of(
              new OffsetForLeaderPartition()
                .setPartition(tp.partition)
                .setLeaderEpoch(currentLeaderEpoch)
            ))
        ))

        val partitionResult = result.head.partitions().get(0)
        assertEquals(Errors.NONE.code, partitionResult.errorCode())
        assertEquals(disklessEndOffset, partitionResult.endOffset())
        verify(jobMock).add(ArgumentMatchers.eq(tp), any())
        verify(jobMock).start()
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  // The epoch of a consumer position past the seal is a diskless leader epoch, and the consumer
  // truncates to the returned end offset when that offset is below its position. The diskless
  // leader epoch goes up when phase 2 starts, so the position can have one below the epoch of the
  // local log.
  @Test
  def testLastOffsetForLeaderEpochRoutesByInitialDisklessLeaderEpoch(): Unit = {
    val topicName = "consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L
    val leo = 13L
    val disklessLeaderEpoch = 5
    val initialDisklessLeaderEpoch = 3
    val disklessEndOffset = 200L

    val disklessResult = new OffsetResultHolder.FileRecordsOrError(
      Optional.empty(),
      Optional.of(new FileRecords.TimestampAndOffset(RecordBatch.NO_TIMESTAMP, disklessEndOffset, Optional.of[Integer](0))))
    val jobMock = Mockito.mock(classOf[FetchOffsetHandler.Job])
    when(jobMock.add(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResult))
    doNothing().when(jobMock).start()
    val fetchOffsetHandlerCtorInit: MockedConstruction.MockInitializer[FetchOffsetHandler] = {
      case (handlerMock, _) =>
        when(handlerMock.createJob()).thenReturn(jobMock)
    }

    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    val fetchOffsetHandlerCtor = mockConstruction(classOf[FetchOffsetHandler], fetchOffsetHandlerCtorInit)
    try {
      val replicaManager = try {
        createReplicaManager(
          List(topicName),
          disklessRemoteStorageConsolidationEnabled = true,
          consolidatingDisklessTopics = Set(topicName),
        )
      } finally {
        fetchOffsetHandlerCtor.close()
      }
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateConsolidatedLocalLogAndCheckpointedHwm(
          replicaManager, tp, log, sealOffset, leo, disklessLeaderEpoch, hw = sealOffset, rollAtSeal = true)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
        when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(tp)).thenReturn(initialDisklessLeaderEpoch)
        when(replicaManager.inklessMetadataView().getLastClassicLeaderEpoch(tp)).thenReturn(0)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)

        val followerDelta = disklessFollowerDelta(
          topicName,
          topicId,
          brokerId,
          leaderId,
          classicToDisklessStartOffset = sealOffset,
          disklessLeaderEpoch = disklessLeaderEpoch,
          classicPrefixInRemoteStorage = true,
          leaderEpoch = disklessLeaderEpoch
        )
        val followerImage = imageFromTopics(followerDelta.apply())
        replicaManager.applyDelta(followerDelta, followerImage)
        val leaderDelta = promoteFollowerToLeaderDelta(followerImage.topics(), topicId, tp.partition(), brokerId)
        replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

        val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
        assertEquals(util.List.of(new EpochEntry(0, 0L), new EpochEntry(disklessLeaderEpoch, sealOffset)),
          partition.localLogOrException.leaderEpochCache.epochEntries)

        def endOffsetFor(leaderEpoch: Int): Long = {
          val result = replicaManager.lastOffsetForLeaderEpoch(Seq(
            new OffsetForLeaderTopic()
              .setTopic(topicName)
              .setPartitions(util.List.of(
                new OffsetForLeaderPartition()
                  .setPartition(tp.partition)
                  .setCurrentLeaderEpoch(partition.getLeaderEpoch)
                  .setLeaderEpoch(leaderEpoch)
              ))
          ))
          val partitionResult = result.head.partitions().get(0)
          assertEquals(Errors.NONE.code, partitionResult.errorCode())
          partitionResult.endOffset()
        }

        assertEquals(disklessEndOffset, endOffsetFor(initialDisklessLeaderEpoch))
        assertEquals(disklessEndOffset, endOffsetFor(disklessLeaderEpoch))
        // Epoch 0 is the classic epoch of the local log. A consumer past the seal with that epoch
        // read records that the partition lost, and the seal tells the consumer to truncate.
        assertEquals(sealOffset, endOffsetFor(0))
        // So does a consumer with a classic epoch that the partition lost with its records.
        assertEquals(sealOffset, endOffsetFor(initialDisklessLeaderEpoch - 1))

        // A partition that switched before the registration kept the initial epoch has only the
        // current diskless leader epoch to compare with.
        when(replicaManager.inklessMetadataView().getInitialDisklessLeaderEpoch(tp))
          .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
        assertEquals(sealOffset, endOffsetFor(initialDisklessLeaderEpoch))
        assertEquals(disklessEndOffset, endOffsetFor(disklessLeaderEpoch))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaFencesSwitchedFollowerBelowSealWhenBecomingLeader(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager]))
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 5L, hw = 5L)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val followerDelta = disklessFollowerDelta(
        topicName,
        topicId,
        brokerId,
        leaderId,
        classicToDisklessStartOffset = sealOffset
      )
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      val leaderDelta = promoteFollowerToLeaderDelta(
        followerImage.topics(),
        topicId,
        tp.partition(),
        brokerId
      )
      replicaManager.applyDelta(leaderDelta, imageFromTopics(leaderDelta.apply()))

      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Offline[Partition]],
        s"Promoted leader below the committed seal must be fenced offline, but was $partition")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotStartCatchUpFetcherForNeverSwitchedDisklessFollower(): Unit = {
    // Never-switched diskless topic (seal == -1) on a broker that has no on-disk
    // classic data: there is nothing here to expose to consumers below a seal, and
    // there is no upper bound to fetch up to. Nothing should be done on this path.
    val topicName = "fully-diskless-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaSchedulesFetcherForDisklessFollowerDuringSwitchPending(): Unit = {
    // PENDING window: the topic is already flagged diskless but the controller has
    // not yet committed the seal offset (-2). The leader has already sealed its log
    // and frozen its LEO; followers must keep replicating up to that frozen LEO
    // with a normal ReplicaFetcher. Verify that the first follower-side applyDelta
    // during PENDING arms a fetcher pointing at the leader from the follower's LEO.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 10L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaReschedulesFetcherForDisklessFollowerOnLeaderChangeDuringSwitchPending(): Unit = {
    // PENDING + leader change: if the original leader crashes mid-switch and a
    // new leader is elected, the follower's existing fetcher would still target the
    // dead broker and replication would stall (the leader can never commit the seal
    // because it sees no follower fetch traffic). This test pins down that a new
    // leader epoch during PENDING reschedules the fetcher onto the new leader.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val firstLeaderId = 2
    val secondLeaderId = 0

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      // First apply: leader == firstLeaderId, leaderEpoch == 0.
      val delta1 = disklessFollowerDelta(topicName, topicId, brokerId, firstLeaderId)
      replicaManager.applyDelta(delta1, imageFromTopics(delta1.apply()))

      val firstEndpoint = ClusterImageFixtures.IMAGE1.broker(firstLeaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(firstLeaderId, firstEndpoint.host(), firstEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 10L
      )))

      // Second apply: leader moves to secondLeaderId, leaderEpoch bumps to 1.
      val delta2 = new TopicsDelta(TopicsImage.EMPTY)
      delta2.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      delta2.replay(new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, firstLeaderId, secondLeaderId))
        .setIsr(util.Arrays.asList(brokerId, firstLeaderId, secondLeaderId))
        .setLeader(secondLeaderId)
        .setLeaderEpoch(1)
        .setPartitionEpoch(1)
      )
      replicaManager.applyDelta(delta2, imageFromTopics(delta2.apply()))

      val secondEndpoint = ClusterImageFixtures.IMAGE1.broker(secondLeaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(secondLeaderId, secondEndpoint.host(), secondEndpoint.port()),
        currentLeaderEpoch = 1,
        initOffset = 10L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotRescheduleFetcherForDisklessFollowerDuringSwitchPendingOnSameEpoch(): Unit = {
    // Same leader, same leader epoch: the existing fetcher is still valid, so a
    // second applyDelta during PENDING must not redundantly reschedule it.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 5L)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      // Only the first apply should have armed the fetcher.
      verify(mockFetcherManager, times(1)).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @ParameterizedTest(name = "testApplyDeltaSchedulesSealFetchOnLeaderChangeOnlyInPhaseOne with classicPrefixInRemoteStorage: {0}")
  @ValueSource(booleans = Array(false, true))
  def testApplyDeltaSchedulesSealFetchOnLeaderChangeOnlyInPhaseOne(classicPrefixInRemoteStorage: Boolean): Unit = {
    // In phase 1 of the classic-to-diskless switch, a follower leaves the classic fetcher once it's at
    // the seal and in ISR, and a new leader shrinks ISR for lag. One fetch at the seal must record this
    // follower on the new leader. In phase 2 the leader doesn't shrink, so no fetch is needed.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val firstLeaderId = 2
    val secondLeaderId = 0
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    )
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
      when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(classicPrefixInRemoteStorage)
      when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(!classicPrefixInRemoteStorage)

      val firstDelta = disklessFollowerDelta(topicName, topicId, brokerId, firstLeaderId,
        classicToDisklessStartOffset = sealOffset, classicPrefixInRemoteStorage = classicPrefixInRemoteStorage)
      replicaManager.applyDelta(firstDelta, imageFromTopics(firstDelta.apply()))
      clearInvocations(mockFetcherManager)

      val leaderChangeDelta = new TopicsDelta(TopicsImage.EMPTY)
      leaderChangeDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val leaderChangeRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, firstLeaderId, secondLeaderId))
        .setIsr(util.Arrays.asList(brokerId, firstLeaderId, secondLeaderId))
        .setLeader(secondLeaderId)
        .setLeaderEpoch(1)
        .setPartitionEpoch(1)
      leaderChangeRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
      if (classicPrefixInRemoteStorage)
        leaderChangeRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
      leaderChangeDelta.replay(leaderChangeRecord)
      replicaManager.applyDelta(leaderChangeDelta, imageFromTopics(leaderChangeDelta.apply()))

      if (classicPrefixInRemoteStorage) {
        verify(mockFetcherManager, never()).addFetcherForPartitions(any())
      } else {
        val secondEndpoint = ClusterImageFixtures.IMAGE1.broker(secondLeaderId).listeners().get("PLAINTEXT")
        verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
          topicId = Some(topicId),
          leader = new BrokerEndPoint(secondLeaderId, secondEndpoint.host(), secondEndpoint.port()),
          currentLeaderEpoch = 1,
          initOffset = sealOffset
        )))
      }
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtClassicToDisklessStartOffsetReturnsEmptyAndIdle(): Unit = {
    val followerId = 2
    val sealOffset = 100L
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    ))
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      prepareAlterPartitionSubmit()

      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(partition.getLeaderEpoch))

      assertEmptySealResponseWithoutDisklessIo(data, replicaManager, fetchHandlerCtor, cp, sealOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFollowerFetchAtClassicToDisklessStartOffsetEmptyEvenWhenManagedReplicasDisabled(): Unit = {
    val followerId = 2
    val sealOffset = 100L
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = false,
    ))
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      prepareAlterPartitionSubmit()

      // Fetch past the seal: still the empty placeholder, not INVALID_REQUEST.
      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(partition.getLeaderEpoch),
        fetchOffset = Some(150L))

      assertEmptySealResponseWithoutDisklessIo(data, replicaManager, fetchHandlerCtor, cp, sealOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testFollowerFetchAtSealRecordsFetchStateAndAllowsIsrExpansionWhenEpochMatches(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      // Leader broker (1) hosts the fully-switched partition; follower (2) is assigned but out of ISR.
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      assertFalse(partition.inSyncReplicaIds.contains(followerId),
        "Follower must start outside the ISR")

      // AlterPartition submission is async; hand back an uncompleted future so the ISR-expansion path
      // can run without the mock returning null (which would NPE inside submitAlterPartition).
      doReturn(new CompletableFuture[Any]())
        .when(alterPartitionManager).submit(any(), any())
      clearInvocations(alterPartitionManager)

      // Follower fetches at the seal, carrying the CURRENT leader epoch.
      val fetchParams = new FetchParams(
        followerId, -1L, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), sealOffset, 0L, 1024 * 1024,
            Optional.of(partition.getLeaderEpoch)))

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      // The follower still gets the empty, HW-clamped placeholder (never reads diskless data)...
      val data = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, data.error)
      assertEquals(MemoryRecords.EMPTY, data.records)
      assertEquals(sealOffset, data.highWatermark)

      // ...but because the request epoch matched the leader's, the leader recorded the follower's
      // fetch state at the seal...
      assertEquals(sealOffset, partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      // ...which drives the normal ISR-expansion path for the now caught-up follower.
      verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](_.isr.contains(followerId)))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @ParameterizedTest(name = "{0}: shrinks ISR for lag = {1}")
  @CsvSource(Array("PENDING, true", "PHASE_ONE, true", "PHASE_TWO, false", "BORN_DISKLESS, false"))
  def testMaybeShrinkIsrGatesDisklessPartitionOnSwitchPhase(phase: String, expectShrink: Boolean): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset, followerInIsr = true)
      phase match {
        case "PENDING" =>
          when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
            .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
          when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic(), tp.partition()))
            .thenReturn(true)
        case "PHASE_ONE" =>
          when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)
          when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic(), tp.partition()))
            .thenReturn(true)
          when(replicaManager.inklessMetadataView().classicPrefixWaitingForUploadSeal(tp)).thenReturn(Some(sealOffset))
        case "PHASE_TWO" =>
          when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        case "BORN_DISKLESS" =>
          when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
            .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      }
      assertTrue(partition.inSyncReplicaIds.contains(followerId))
      prepareAlterPartitionSubmit()

      // The follower never fetches from this leader, so it is out of sync once the lag time passes.
      time.sleep(replicaManager.config.replicaLagTimeMaxMs + 1)
      replicaManager.maybeShrinkIsr()

      if (expectShrink)
        verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](!_.isr.contains(followerId)))
      else
        verify(alterPartitionManager, never()).submit(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testMaybeShrinkIsrRemovesStalledFollowerBelowFrozenLeoWhileSwitchPending(): Unit = {
    // While the switch is pending, the leader is sealed, so its log end offset is frozen, and the seal
    // commits only once the high watermark reaches it. A follower in ISR that stops fetching below the log
    // end offset holds the high watermark below it until the shrink removes the follower.
    val followerId = 2
    val leo = 10L
    val stalledAt = 5L
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, leo, followerInIsr = true)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic(), tp.partition()))
        .thenReturn(true)
      partition.seal()
      // The follower replicated up to stalledAt and then stopped fetching.
      partition.localLogOrException.updateHighWatermark(stalledAt)
      assertEquals(stalledAt, partition.localLogOrException.highWatermark)
      assertEquals(leo, partition.localLogOrException.logEndOffset)
      prepareAlterPartitionSubmit()

      time.sleep(replicaManager.config.replicaLagTimeMaxMs + 1)
      replicaManager.maybeShrinkIsr()

      verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](!_.isr.contains(followerId)))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @ParameterizedTest(name = "followerFetchedAtSeal: {0}")
  @ValueSource(booleans = Array(true, false))
  def testMaybeShrinkIsrCapsLagAtSealWhenPhaseOneLeaderKeepsConsolidatedSuffix(followerFetchedAtSeal: Boolean): Unit = {
    // The leader records a follower fetch at the seal, so lag against the leader's log end offset would
    // remove a follower that holds the whole prefix. A follower that never fetches still lags on the prefix.
    val followerId = 2
    val sealOffset = 10L
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("consolidating-topic", 0))
      val replicaManager = createReplicaManager(
        List(topicIdPartition.topic()),
        topicIdMapping = Map(topicIdPartition.topic() -> topicIdPartition.topicId()),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicIdPartition.topic()),
      )
      try {
        val partition = setupPhaseOneLeaderWithConsolidatedSuffix(replicaManager, topicIdPartition, followerId,
          followerInIsr = true, sealOffset, highWatermark = sealOffset)
        if (followerFetchedAtSeal) {
          val data = fetchFollowerAtSeal(
            replicaManager, topicIdPartition, followerId, sealOffset, Optional.of(partition.getLeaderEpoch))
          assertEquals(Errors.NONE, data.error)
          assertEquals(sealOffset, partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
        }
        prepareAlterPartitionSubmit()

        time.sleep(replicaManager.config.replicaLagTimeMaxMs + 1)
        replicaManager.maybeShrinkIsr()

        if (followerFetchedAtSeal)
          verify(alterPartitionManager, never()).submit(any(), any())
        else
          verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](!_.isr.contains(followerId)))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testFollowerFetchAtSealJoinsIsrWhenPhaseOneLeaderKeepsConsolidatedSuffix(): Unit = {
    // The leader's high watermark and leader epoch start offset are both past the seal. A follower at the
    // seal holds the whole prefix, so it joins ISR anyway.
    val followerId = 2
    val sealOffset = 10L
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager])
    try {
      val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("consolidating-topic", 0))
      val replicaManager = createReplicaManager(
        List(topicIdPartition.topic()),
        topicIdMapping = Map(topicIdPartition.topic() -> topicIdPartition.topicId()),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicIdPartition.topic()),
      )
      try {
        val partition = setupPhaseOneLeaderWithConsolidatedSuffix(replicaManager, topicIdPartition, followerId,
          followerInIsr = false, sealOffset, highWatermark = sealOffset + 3)
        assertTrue(partition.localLogOrException.highWatermark > sealOffset)
        prepareAlterPartitionSubmit()

        val data = fetchFollowerAtSeal(
          replicaManager, topicIdPartition, followerId, sealOffset, Optional.of(partition.getLeaderEpoch))

        assertEquals(Errors.NONE, data.error)
        verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](_.isr.contains(followerId)))
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testMaybeShrinkIsrKeepsFollowerAtOldSealWhenOperatorLowersPhaseOneSeal(): Unit = {
    // An operator re-seal keeps the leader epoch, so the follower doesn't fetch at the lowered seal and the
    // leader keeps its recorded offset at the old seal. The follower still holds the whole lowered prefix.
    val followerId = 2
    val sealOffset = 10L
    val loweredSeal = 7L
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("switched-topic", 0))
    val tp = topicIdPartition.topicPartition()
    val replicaManager = createReplicaManager(
      List(tp.topic()),
      topicIdMapping = Map(tp.topic() -> topicIdPartition.topicId()),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
    )
    try {
      val (partition, image) =
        setupPhaseOneLeaderAtSeal(replicaManager, topicIdPartition, followerId, followerInIsr = true, sealOffset)
      val data = fetchFollowerAtSeal(
        replicaManager, topicIdPartition, followerId, sealOffset, Optional.of(partition.getLeaderEpoch))
      assertEquals(Errors.NONE, data.error)
      assertEquals(sealOffset, partition.getReplica(followerId).get.stateSnapshot.logEndOffset)

      val leaderEpoch = partition.getLeaderEpoch
      lowerPhaseOneSeal(replicaManager, topicIdPartition, image, loweredSeal)
      assertEquals(leaderEpoch, partition.getLeaderEpoch)
      assertEquals(loweredSeal, partition.localLogOrException.logEndOffset)
      assertEquals(sealOffset, partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      prepareAlterPartitionSubmit()

      time.sleep(replicaManager.config.replicaLagTimeMaxMs + 1)
      replicaManager.maybeShrinkIsr()

      verify(alterPartitionManager, never()).submit(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtLoweredSealJoinsIsrWhenOperatorLowersPhaseOneSeal(): Unit = {
    // The leader epoch starts at the old seal, and an operator re-seal keeps it. A follower at the lowered
    // seal holds the whole lowered prefix, so it joins ISR anyway.
    val followerId = 2
    val sealOffset = 10L
    val loweredSeal = 7L
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("switched-topic", 0))
    val tp = topicIdPartition.topicPartition()
    val replicaManager = createReplicaManager(
      List(tp.topic()),
      topicIdMapping = Map(tp.topic() -> topicIdPartition.topicId()),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
    )
    try {
      val (partition, image) =
        setupPhaseOneLeaderAtSeal(replicaManager, topicIdPartition, followerId, followerInIsr = false, sealOffset)
      lowerPhaseOneSeal(replicaManager, topicIdPartition, image, loweredSeal)
      assertEquals(loweredSeal, partition.localLogOrException.logEndOffset)
      assertEquals(loweredSeal, partition.localLogOrException.highWatermark)
      prepareAlterPartitionSubmit()

      val data = fetchFollowerAtSeal(
        replicaManager, topicIdPartition, followerId, loweredSeal, Optional.of(partition.getLeaderEpoch))

      assertEquals(Errors.NONE, data.error)
      assertEquals(loweredSeal, partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      verify(alterPartitionManager).submit(any(), argThat[LeaderAndIsr](_.isr.contains(followerId)))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealReturnsPartitionErrorWhenBrokerEpochStale(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      val currentBrokerEpoch = replicaManager.metadataCache.getAliveBrokerEpoch(followerId).get.longValue()
      val staleBrokerEpoch = currentBrokerEpoch - 1L
      assertTrue(staleBrokerEpoch >= 0L)

      doReturn(new CompletableFuture[Any]())
        .when(alterPartitionManager).submit(any(), any())
      clearInvocations(alterPartitionManager)

      val fetchParams = new FetchParams(
        followerId, staleBrokerEpoch, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), sealOffset, 0L, 1024 * 1024,
            Optional.of(partition.getLeaderEpoch)))

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      assertNotNull(responseData)
      val data = responseData(disklessTopicPartition)
      assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, data.error)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET, data.highWatermark)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET, data.logStartOffset)
      assertEquals(MemoryRecords.EMPTY, data.records)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET,
        partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      verify(alterPartitionManager, never()).submit(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealIsolatesOffsetOutOfRangeError(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val validTopicPartition = new TopicIdPartition(
      disklessTopicPartition.topicId(), 1, disklessTopicPartition.topic())
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val invalidEpochPartition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      val validPartition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, validTopicPartition, followerId, sealOffset)
      val brokerEpoch = replicaManager.metadataCache.getAliveBrokerEpoch(followerId).get.longValue()

      doReturn(new CompletableFuture[Any]())
        .when(alterPartitionManager).submit(any(), any())
      clearInvocations(alterPartitionManager)

      val fetchParams = new FetchParams(
        followerId, brokerEpoch, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(
            disklessTopicPartition.topicId(),
            sealOffset,
            0L,
            1024 * 1024,
            Optional.of(invalidEpochPartition.getLeaderEpoch),
            Optional.of(invalidEpochPartition.getLeaderEpoch + 1)),
        validTopicPartition ->
          new PartitionData(
            validTopicPartition.topicId(),
            sealOffset,
            0L,
            1024 * 1024,
            Optional.of(validPartition.getLeaderEpoch))
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      assertNotNull(responseData)
      assertEquals(2, responseData.size)

      val invalidEpochData = responseData(disklessTopicPartition)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, invalidEpochData.error)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET, invalidEpochData.highWatermark)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET, invalidEpochData.logStartOffset)
      assertEquals(MemoryRecords.EMPTY, invalidEpochData.records)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET,
        invalidEpochPartition.getReplica(followerId).get.stateSnapshot.logEndOffset)

      val validData = responseData(validTopicPartition)
      assertEquals(Errors.NONE, validData.error)
      assertEquals(sealOffset, validData.highWatermark)
      assertEquals(MemoryRecords.EMPTY, validData.records)
      assertEquals(sealOffset, validPartition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      verify(alterPartitionManager, times(1)).submit(
        ArgumentMatchers.eq(new org.apache.kafka.server.common.TopicIdPartition(
          validTopicPartition.topicId(), validTopicPartition.partition())),
        any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Local retention deleted every local segment of an idle phase 2 leader, so its local log is an empty active
  // segment past the seal, and a read at the seal is out of range. The leader validates the fetch of a follower
  // that rebuilt its log up to that offset at its local log start.
  @Test
  def testFollowerFetchPastSealSucceedsWhenLeaderLocalLogStartsPastSeal(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val localLogStartOffset = 20L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset, followerInIsr = true)
      partition.truncateFullyAndStartAt(localLogStartOffset, isFuture = false, Optional.of[java.lang.Long](0L))
      partition.localLogOrException.maybeIncrementLocalLogStartOffset(localLogStartOffset,
        LogStartOffsetIncrementReason.LeaderOffsetIncremented)
      assertEquals(localLogStartOffset, partition.localLogOrException.localLogStartOffset)
      assertEquals(localLogStartOffset, partition.localLogOrException.logEndOffset)

      val data = fetchFollowerAtSeal(replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(partition.getLeaderEpoch), fetchOffset = Some(localLogStartOffset))

      assertEquals(Errors.NONE, data.error)
      assertEquals(MemoryRecords.EMPTY, data.records)
      assertEquals(sealOffset, data.highWatermark)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealReturnsDivergingEpochAndSkipsIsrExpansion(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      val leaderId = replicaManager.config.brokerId
      val leaderEpoch = partition.getLeaderEpoch + 2
      partition.makeLeader(
        partitionRegistration(
          leaderId,
          leaderEpoch,
          isr = Array(leaderId),
          partitionEpoch = partition.getPartitionEpoch + 1,
          replicas = Array(leaderId, followerId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        None)

      doReturn(new CompletableFuture[Any]())
        .when(alterPartitionManager).submit(any(), any())
      clearInvocations(alterPartitionManager)

      val fetchParams = new FetchParams(
        followerId, -1L, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(
            disklessTopicPartition.topicId(),
            sealOffset,
            0L,
            1024 * 1024,
            Optional.of(leaderEpoch),
            Optional.of(leaderEpoch - 1)))

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      val data = responseData(disklessTopicPartition)
      assertEquals(Errors.NONE, data.error)
      assertEquals(MemoryRecords.EMPTY, data.records)
      assertTrue(data.divergingEpoch.isPresent)
      assertEquals(0, data.divergingEpoch.get.epoch)
      assertEquals(sealOffset, data.divergingEpoch.get.endOffset)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET,
        partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
      verify(alterPartitionManager, never()).submit(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealWithNewerLeaderEpochSkipsFetchState(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      prepareAlterPartitionSubmit()

      // Ordinary leader-election race: the follower applied epoch N+1, this broker still has N.
      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(partition.getLeaderEpoch + 1))

      assertRejectedSealFetch(data, Errors.UNKNOWN_LEADER_EPOCH)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET,
        partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealWithFencedLeaderEpochSkipsFetchState(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      val fencedEpoch = partition.getLeaderEpoch
      val leaderId = replicaManager.config.brokerId
      partition.makeLeader(
        partitionRegistration(
          leaderId,
          leaderEpoch = fencedEpoch + 1,
          isr = Array(leaderId),
          partitionEpoch = partition.getPartitionEpoch + 1,
          replicas = Array(leaderId, followerId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        None)
      prepareAlterPartitionSubmit()

      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(fencedEpoch))

      assertRejectedSealFetch(data, Errors.FENCED_LEADER_EPOCH)
      assertEquals(UnifiedLog.UNKNOWN_OFFSET,
        partition.getReplica(followerId).get.stateSnapshot.logEndOffset)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealFromRemovedReplicaReturnsUnknownLeaderEpoch(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      val leaderId = replicaManager.config.brokerId
      val leaderEpoch = partition.getLeaderEpoch
      // Reassignment drops the follower and leaves leaderEpoch unchanged, so the request
      // epoch still matches and only replica membership fails.
      partition.makeLeader(
        partitionRegistration(
          leaderId,
          leaderEpoch,
          isr = Array(leaderId),
          partitionEpoch = partition.getPartitionEpoch + 1,
          replicas = Array(leaderId)),
        isNew = false,
        new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
        None)
      assertTrue(partition.getReplica(followerId).isEmpty)
      prepareAlterPartitionSubmit()

      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(leaderEpoch))

      assertRejectedSealFetch(data, Errors.UNKNOWN_LEADER_EPOCH)
      assertTrue(partition.getReplica(followerId).isEmpty)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchAtSealReturnsStorageErrorWhenLogDirOffline(): Unit = {
    val followerId = 2
    val sealOffset = 5L
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      topicIdMapping = Map(disklessTopicPartition.topic() -> disklessTopicPartition.topicId()),
      disklessManagedReplicasEnabled = true,
    )
    try {
      val partition = setupSwitchedLeaderWithOutOfSyncFollower(
        replicaManager, disklessTopicPartition, followerId, sealOffset)
      prepareAlterPartitionSubmit()
      replicaManager.markPartitionOffline(disklessTopicPartition.topicPartition())

      val data = fetchFollowerAtSeal(
        replicaManager, disklessTopicPartition, followerId, sealOffset,
        Optional.of(partition.getLeaderEpoch))

      assertRejectedSealFetch(data, Errors.KAFKA_STORAGE_ERROR)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFollowerFetchBelowClassicToDisklessStartOffsetReadsFromClassicLog(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val cp = mock(classOf[ControlPlane])
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      controlPlane = Some(cp),
      disklessManagedReplicasEnabled = true,
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)

      // Below the seal offset the follower should still be able to catch up via classic.
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), RECORDS),
          Optional.empty(), 100L, 0L, 100L, 0L, 0L, OptionalLong.empty(), Errors.NONE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        1, 1L, // follower fetch
        0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition -> new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val responseCallback = (response: Seq[(TopicIdPartition, FetchPartitionData)]) => {
        responseData = response.toMap
      }
      replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, responseCallback)

      assertNotNull(responseData)
      assertEquals(1, responseData.size)
      assertEquals(RECORDS, responseData(disklessTopicPartition).records)
      verify(replicaManager, times(1)).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      verify(cp, never()).findBatches(any(), any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testIsPartitionSwitchedFromClassicToDiskless(): Unit = {
    val replicaManager = spy(createReplicaManager(List(disklessTopicPartition.topic())))
    try {
      val tp = disklessTopicPartition.topicPartition()

      val classicTp = classicTopicPartition.topicPartition()
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(classicTp))
        .thenReturn(100L)
      assertFalse(replicaManager.isPartitionSwitchedFromClassicToDiskless(classicTopicPartition))

      // Diskless but never-switched partition: classicToDisklessStartOffset == -1.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      assertFalse(replicaManager.isPartitionSwitchedFromClassicToDiskless(disklessTopicPartition))

      // Switch pending: classicToDisklessStartOffset == -2 (sealed but offset not committed).
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      assertFalse(replicaManager.isPartitionSwitchedFromClassicToDiskless(disklessTopicPartition))

      // Switched (just sealed, seal at offset 0).
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(0L)
      assertTrue(replicaManager.isPartitionSwitchedFromClassicToDiskless(disklessTopicPartition))

      // Switched (seal at a later offset).
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(100L)
      assertTrue(replicaManager.isPartitionSwitchedFromClassicToDiskless(disklessTopicPartition))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testIsManagedConsolidatingDisklessPartitionTrueForConsolidatingTopic(): Unit = {
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()))
    try {
      assertTrue(replicaManager.isManagedConsolidatingDisklessPartition(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testIsManagedConsolidatingDisklessPartitionFalseForNonConsolidatingTopic(): Unit = {
    val replicaManager = createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true)
    try {
      assertFalse(replicaManager.isManagedConsolidatingDisklessPartition(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // During the seal window diskless holds nothing, so a non-leader replica has no fallback for an
  // offset its local log has not replicated yet. Leader-only reads keep the consumer retrying
  // instead of resetting on OFFSET_OUT_OF_RANGE.
  @Test
  def testIsManagedConsolidatingDisklessPartitionFalseWhileSwitchPending(): Unit = {
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic())))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      assertFalse(replicaManager.isManagedConsolidatingDisklessPartition(disklessTopicPartition.topicPartition()))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Stubs a non-leader partition whose local log is only reachable with requireLeader = false, so a
  // read that keeps the leader-only requirement surfaces as NOT_LEADER_OR_FOLLOWER.
  private def stubNonLeaderPartitionForReplicaRead(replicaManager: ReplicaManager): Unit = {
    val mockPartition = mock(classOf[Partition])
    val mockLog = mock(classOf[UnifiedLog])
    when(mockPartition.topicId).thenReturn(Some(disklessTopicPartition.topicId()))
    when(mockPartition.isLeader).thenReturn(false)
    when(mockPartition.localLogWithEpochOrThrow(any(), ArgumentMatchers.eq(true)))
      .thenThrow(new NotLeaderOrFollowerException("Broker is not the leader for this partition"))
    when(mockPartition.localLogWithEpochOrThrow(any(), ArgumentMatchers.eq(false)))
      .thenReturn(mockLog)
    when(mockPartition.fetchRecords(any(), any(), anyLong(), anyInt(), anyBoolean(), anyBoolean(), anyBoolean()))
      .thenReturn(new LogReadInfo(
        new FetchDataInfo(new LogOffsetMetadata(50L, 0L, 0), RECORDS),
        Optional.empty(), 100L, 0L, 100L, 100L))
    doReturn(mockPartition).when(replicaManager)
      .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
  }

  private def readFromLogAsOlderConsumer(replicaManager: ReplicaManager): LogReadResult = {
    val fetchParams = new FetchParams(
      FetchRequest.ORDINARY_CONSUMER_ID, -1L,
      0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
    )
    val fetchInfos = Seq(
      disklessTopicPartition ->
        new PartitionData(disklessTopicPartition.topicId(), 50L, 0L, 1024, Optional.empty())
    )
    replicaManager.readFromLog(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA, readFromPurgatory = false)
      .head._2
  }

  // The behavior the predicate exists for: AZ routing points a pre-KIP-392 consumer (no
  // clientMetadata, so no preferred-read-replica negotiation) at a replica that is not the
  // partition leader, and the read must be authorized against that replica's local log.
  @Test
  def testReadFromLogAllowsReplicaConsumerReadOnManagedConsolidatingPartition(): Unit = {
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic())))
    try {
      // Never switched, so only isManagedConsolidatingDisklessPartition can grant the override.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubNonLeaderPartitionForReplicaRead(replicaManager)

      val result = readFromLogAsOlderConsumer(replicaManager)

      assertEquals(Errors.NONE, result.error)
      assertEquals(RECORDS, result.info.records)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testReadFromLogKeepsLeaderOnlyWhenConsolidationDisabled(): Unit = {
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = false,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic())))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubNonLeaderPartitionForReplicaRead(replicaManager)

      assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, readFromLogAsOlderConsumer(replicaManager).error)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // The gauge must see a stalled replica whether or not consumers are reading it, which is what the
  // fetch-rate meter cannot do once consumers move past the frozen log end offset.
  @Test
  def testConsolidationHighWatermarkLagPartitionCountCountsUncommittedLocalData(): Unit = {
    val topicName = disklessTopicPartition.topic()
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = spy(createReplicaManager(
      List(topicName),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(topicName)))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(disklessTopicPartition.topicId()))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 10L, hw = 4L)
      val partition = replicaManager.createPartition(tp)
      partition.log = Some(log)

      assertEquals(1, replicaManager.consolidationHighWatermarkLagPartitionCount,
        "A consolidating partition holding data below its high watermark must be counted")

      // A pending switch serves every offset locally and waits for its high watermark, so the same
      // lag carries no object-storage cost and must not be counted.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      assertEquals(0, replicaManager.consolidationHighWatermarkLagPartitionCount,
        "A switch-pending partition must not be counted")
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      assertEquals(1, replicaManager.consolidationHighWatermarkLagPartitionCount)

      log.maybeUpdateHighWatermark(10L)
      assertEquals(0, replicaManager.consolidationHighWatermarkLagPartitionCount,
        "Once the high watermark reaches the log end offset the partition can serve what it holds")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // Viktor's review case on #774: seal 100, this replica at LEO 10, consumer at 55. The seal floor puts
  // the read on the local path, which cannot serve 55, so the consumer resets. The meter is the only
  // record that it happened.
  @Test
  def testFetchConsolidatingBelowSealAboveLeoRecordsMissingPrefix(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      stubConsolidatingPartitionWithLocalLeo(replicaManager, localLeo = 10L)
      doReturn(Seq(disklessTopicPartition ->
        new LogReadResult(
          new FetchDataInfo(new LogOffsetMetadata(55L, 0L, 0), MemoryRecords.EMPTY),
          Optional.empty(), 10L, 0L, 10L, 0L, 0L, OptionalLong.empty(), Errors.OFFSET_OUT_OF_RANGE
        ))
      ).when(replicaManager).readFromLog(any(), any(), any(), any())

      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 55L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      val missingBefore = yammerMeterCount("DisklessSwitchedPrefixMissingFetchRate")
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      waitForFetchResponse(responseData)
      verify(replicaManager, atLeastOnce()).readFromLog(any(), any(), any(), any())
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
      assertEquals(missingBefore + 1L, yammerMeterCount("DisklessSwitchedPrefixMissingFetchRate"),
        "A below-seal read this replica cannot serve must be recorded")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  // A below-seal offset this replica has not replicated yet is valid on the leader, so answering
  // OFFSET_OUT_OF_RANGE would reset the consumer over a range that is only missing here. The fetch
  // must wait for this replica instead: empty, and parked rather than answered at once.
  @Test
  def testFetchConsolidatingBelowSealAboveLeoWaitsInsteadOfResetting(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic()),
      delayedFetchPurgatory = Some(fetchPurgatory),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(100L)
      // The real read path runs here: a fetch at 55 against a log that ends at 10 throws
      // OffsetOutOfRangeException, and the carve-out turns it into an empty successful read.
      val mockPartition = mock(classOf[Partition])
      val mockLog = mock(classOf[UnifiedLog])
      when(mockLog.logEndOffset).thenReturn(10L)
      when(mockLog.highWatermark).thenReturn(10L)
      when(mockLog.logStartOffset).thenReturn(0L)
      when(mockLog.lastStableOffset).thenReturn(10L)
      when(mockLog.remoteLogEnabled()).thenReturn(false)
      when(mockPartition.log).thenReturn(Some(mockLog))
      when(mockPartition.topicId).thenReturn(Some(disklessTopicPartition.topicId()))
      when(mockPartition.isLeader).thenReturn(true)
      when(mockPartition.localLogWithEpochOrThrow(any(), anyBoolean())).thenReturn(mockLog)
      when(mockPartition.fetchRecords(any(), any(), anyLong(), anyInt(), anyBoolean(), anyBoolean(), anyBoolean()))
        .thenThrow(new OffsetOutOfRangeException("Received request for offset 55 but we only have up to 10"))
      val endOffsetMetadata = new LogOffsetMetadata(10L, 0L, 0)
      when(mockPartition.fetchOffsetSnapshot(any(), any()))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
      doReturn(Right(mockPartition)).when(replicaManager)
        .getPartitionOrError(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))
      doReturn(mockPartition).when(replicaManager)
        .getPartitionOrException(ArgumentMatchers.eq(disklessTopicPartition.topicPartition()))

      val maxWaitMs = 30000L
      val fetchParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L,
        maxWaitMs, 1024, 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = Seq(
        disklessTopicPartition ->
          new PartitionData(disklessTopicPartition.topicId(), 55L, 0L, 1024, Optional.empty())
      )

      @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
      replicaManager.fetchMessages(
        fetchParams,
        fetchInfos,
        QuotaFactory.UNBOUNDED_QUOTA,
        response => responseData = response.toMap)

      assertEquals(1, fetchPurgatory.watched(),
        "The fetch must wait for this replica to catch up, not be answered at once")
      assertNull(responseData)

      timer.advanceClock(maxWaitMs + 1)
      waitForFetchResponse(responseData)
      assertEquals(Errors.NONE, responseData(disklessTopicPartition).error,
        "A below-seal offset missing only on this replica must not reset the consumer")
      assertEquals(0, responseData(disklessTopicPartition).records.sizeInBytes)
      verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  @Test
  def testDisklessSwitchedPrefixLagMeasuresWhatTheReplicaHasNotReplicated(): Unit = {
    val tp = disklessTopicPartition.topicPartition()
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic())))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(disklessTopicPartition.topicId()))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 5L, hw = 5L)
      val partition = replicaManager.createPartition(tp)
      partition.log = Some(log)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)
      assertEquals(5L, replicaManager.disklessSwitchedPrefixLag,
        "The lag is the records below the seal this replica has not replicated")

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(7L)
      assertEquals(2L, replicaManager.disklessSwitchedPrefixLag,
        "It falls as the replica catches up, which is what shows progress")

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(5L)
      assertEquals(0L, replicaManager.disklessSwitchedPrefixLag,
        "A replica that reached the seal holds the whole prefix")

      // A consolidated suffix puts LEO past the seal; the lag must not go negative.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(3L)
      assertEquals(0L, replicaManager.disklessSwitchedPrefixLag)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      assertEquals(0L, replicaManager.disklessSwitchedPrefixLag,
        "A partition that never switched has no classic prefix to miss")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaSkipsPartitionForDisklessTopicWithoutLocalLog(): Unit = {
    val topicName = "fully-diskless-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1

    val replicaManager = spy(createReplicaManager(List(topicName)))
    try {
      // Never-switched diskless topic: no local log on this broker AND no committed
      // classicToDisklessStartOffset. Without an explicit stub Mockito would return
      // 0L which means "switched, seal at offset 0" -- not what this test models.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)

      val delta = new TopicsDelta(TopicsImage.EMPTY)
      delta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      delta.replay(new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, brokerId + 1))
        .setIsr(util.Arrays.asList(brokerId, brokerId + 1))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      )
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      // No partition should be created for a diskless topic without local data.
      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaCreatesPartitionAndStartsCatchUpFetcherForNewlyAddedDisklessReplica(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      // Newly added replica on a *switched* diskless topic: no local log yet, but
      // the topic has a committed classicToDisklessStartOffset (seal). The broker
      // needs to create a local log on the fly and arm a catch-up fetcher to
      // backfill the classic-era prefix from another replica, so it can later
      // serve reads below the seal if leadership moves to it.
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)
      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(10L)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      // makeFollower must have created the local log + Partition object.
      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]], "Partition should be online")
      assertTrue(replicaManager.logManager.getLog(tp).isPresent, "Local log should be created")
      val onlinePartition = partition.asInstanceOf[HostedPartition.Online[Partition]].partition
      assertFalse(onlinePartition.isLeader, "Partition should be follower")
      assertTrue(onlinePartition.isSealed, "Partition should be sealed")

      // Fresh log starts empty (LEO == HW == 0 < seal == 10), so a catch-up fetcher
      // must be armed against the leader with initialFetchOffset == 0.
      val leaderEndpoint = ClusterImageFixtures.IMAGE1.broker(leaderId).listeners().get("PLAINTEXT")
      verify(mockFetcherManager).addFetcherForPartitions(Map(tp -> InitialFetchState(
        topicId = Some(topicId),
        leader = new BrokerEndPoint(leaderId, leaderEndpoint.host(), leaderEndpoint.port()),
        currentLeaderEpoch = 0,
        initOffset = 0L
      )))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotStartCatchUpFetcherForNewlyAddedReplicaWhenSwitchPending(): Unit = {
    // A newly added replica must NOT spin up a local log + catch-up fetcher while
    // the switch is still pending (seal == -2). There is no upper bound to
    // fetch up to yet, and the controller will re-trigger applyLocalFollowersDelta
    // once it commits the seal (bumping partitionEpoch), at which point the
    // standard path will create the log and arm the fetcher.
    val topicName = "pending-switch-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      List(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val delta = disklessFollowerDelta(topicName, topicId, brokerId, leaderId)
      replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

      assertEquals(new HostedPartition.None[Partition], replicaManager.getPartition(tp))
      assertTrue(replicaManager.logManager.getLog(tp).isEmpty)
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  private def setupHybridLeaderPartition(replicaManager: ReplicaManager,
                                         topicIdPartition: TopicIdPartition,
                                         localEndOffset: Long): Partition = {
    val topicDelta = new TopicsDelta(TopicsImage.EMPTY)
    topicDelta.replay(new TopicRecord()
      .setName(topicIdPartition.topic())
      .setTopicId(topicIdPartition.topicId()))
    topicDelta.replay(new PartitionRecord()
      .setTopicId(topicIdPartition.topicId())
      .setPartitionId(topicIdPartition.partition())
      .setLeader(replicaManager.config.brokerId)
      .setLeaderEpoch(0)
      .setPartitionEpoch(0)
      .setReplicas(List[Integer](replicaManager.config.brokerId).asJava)
      .setIsr(List[Integer](replicaManager.config.brokerId).asJava))

    val (partition, _) = replicaManager.getOrCreatePartition(
      topicIdPartition.topicPartition(),
      topicDelta,
      topicIdPartition.topicId()).get
    partition.makeLeader(
      partitionRegistration(
        replicaManager.config.brokerId,
        leaderEpoch = 0,
        isr = Array(replicaManager.config.brokerId),
        partitionEpoch = 0,
        replicas = Array(replicaManager.config.brokerId)),
      isNew = false,
      new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
      None)

    if (localEndOffset > 0) {
      val records = (0L until localEndOffset).map { i =>
        new SimpleRecord(s"key-$i".getBytes, s"value-$i".getBytes)
      }.toArray
      val log = partition.localLogOrException
      log.appendAsLeader(MemoryRecords.withRecords(0L, Compression.NONE, 0, records: _*), 0)
      log.updateHighWatermark(localEndOffset)
    }
    partition
  }

  /**
   * Like [[setupHybridLeaderPartition]] but assigns an extra follower replica that starts OUT of the
   * ISR, and seals the local classic log at `sealOffset` (LEO == HW == sealOffset). Used to exercise
   * the switched-follower fetch path on the leader, where a caught-up follower must be re-admitted to
   * the ISR via `updateFollowerFetchState`. Registers the cluster brokers in the metadata cache so the
   * follower can pass the leader's ISR-eligibility (alive, unfenced) check.
   */
  private def prepareAlterPartitionSubmit(): Unit = {
    doReturn(new CompletableFuture[Any]())
      .when(alterPartitionManager).submit(any(), any())
    clearInvocations(alterPartitionManager)
  }

  private def fetchFollowerAtSeal(
    replicaManager: ReplicaManager,
    topicIdPartition: TopicIdPartition,
    followerId: Int,
    sealOffset: Long,
    currentLeaderEpoch: Optional[Integer],
    fetchOffset: Option[Long] = None
  ): FetchPartitionData = {
    val offset = fetchOffset.getOrElse(sealOffset)
    val fetchParams = new FetchParams(
      followerId, -1L, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
    val fetchInfos = Seq(
      topicIdPartition ->
        new PartitionData(topicIdPartition.topicId(), offset, 0L, 1024 * 1024, currentLeaderEpoch))
    @volatile var responseData: Map[TopicIdPartition, FetchPartitionData] = null
    replicaManager.fetchMessages(fetchParams, fetchInfos, QuotaFactory.UNBOUNDED_QUOTA,
      response => responseData = response.toMap)
    assertNotNull(responseData)
    responseData(topicIdPartition)
  }

  private def assertEmptySealResponseWithoutDisklessIo(
    data: FetchPartitionData,
    replicaManager: ReplicaManager,
    fetchHandlerCtor: MockedConstruction[FetchHandler],
    cp: ControlPlane,
    sealOffset: Long
  ): Unit = {
    assertEquals(Errors.NONE, data.error)
    assertEquals(MemoryRecords.EMPTY, data.records)
    assertEquals(sealOffset, data.highWatermark)
    // logStartOffset=0 so the follower does not advance its local start and drop classic data.
    assertEquals(0L, data.logStartOffset)
    verify(replicaManager, never()).readFromLog(any(), any(), any(), any())
    verify(fetchHandlerCtor.constructed().get(0), never()).handle(any(), any())
    verify(cp, never()).findBatches(any(), any(), any())
  }

  private def assertRejectedSealFetch(data: FetchPartitionData, expectedError: Errors): Unit = {
    assertEquals(expectedError, data.error)
    assertEquals(MemoryRecords.EMPTY, data.records)
    assertEquals(UnifiedLog.UNKNOWN_OFFSET, data.highWatermark)
    assertEquals(UnifiedLog.UNKNOWN_OFFSET, data.logStartOffset)
    verify(alterPartitionManager, never()).submit(any(), any())
  }

  private def setupSwitchedLeaderWithOutOfSyncFollower(replicaManager: ReplicaManager,
                                                       topicIdPartition: TopicIdPartition,
                                                       followerId: Int,
                                                       sealOffset: Long,
                                                       followerInIsr: Boolean = false): Partition = {
    val leaderId = replicaManager.config.brokerId
    val isr = if (followerInIsr) List(leaderId, followerId) else List(leaderId)
    // ClusterImageFixtures.IMAGE1 registers brokers 1 (leader) and 2 (follower) as alive/unfenced, which
    // is what isReplicaIsrEligible consults via metadataCache.getAliveBrokerEpoch on the leader.
    replicaManager.metadataCache.asInstanceOf[KRaftMetadataCache].setImage(imageFromTopics(TopicsImage.EMPTY))

    val topicDelta = new TopicsDelta(TopicsImage.EMPTY)
    topicDelta.replay(new TopicRecord()
      .setName(topicIdPartition.topic())
      .setTopicId(topicIdPartition.topicId()))
    topicDelta.replay(new PartitionRecord()
      .setTopicId(topicIdPartition.topicId())
      .setPartitionId(topicIdPartition.partition())
      .setLeader(leaderId)
      .setLeaderEpoch(0)
      .setPartitionEpoch(0)
      .setReplicas(List[Integer](leaderId, followerId).asJava)
      .setIsr(isr.map(Integer.valueOf).asJava))

    val (partition, _) = replicaManager.getOrCreatePartition(
      topicIdPartition.topicPartition(),
      topicDelta,
      topicIdPartition.topicId()).get
    partition.makeLeader(
      partitionRegistration(
        leaderId,
        leaderEpoch = 0,
        isr = isr.toArray,
        partitionEpoch = 0,
        replicas = Array(leaderId, followerId)),
      isNew = false,
      new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava),
      None)

    val records = (0L until sealOffset).map { i =>
      new SimpleRecord(s"key-$i".getBytes, s"value-$i".getBytes)
    }.toArray
    val log = partition.localLogOrException
    log.appendAsLeader(MemoryRecords.withRecords(0L, Compression.NONE, 0, records: _*), 0)
    log.updateHighWatermark(sealOffset)

    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicIdPartition.topicPartition()))
      .thenReturn(sealOffset)
    partition
  }

  // Models a leader that consolidated in phase 1 of the classic-to-diskless switch before an upgrade:
  // applyDelta keeps its consolidated suffix above the seal, and its leader epoch starts at the end of it.
  private def setupPhaseOneLeaderWithConsolidatedSuffix(replicaManager: ReplicaManager,
                                                        topicIdPartition: TopicIdPartition,
                                                        followerId: Int,
                                                        followerInIsr: Boolean,
                                                        sealOffset: Long,
                                                        highWatermark: Long): Partition = {
    val tp = topicIdPartition.topicPartition()
    val leaderId = replicaManager.config.brokerId
    val logEndOffset = sealOffset + 3
    val disklessLeaderEpoch = 5
    // ClusterImageFixtures.IMAGE1 registers the follower as alive, which ISR expansion requires.
    replicaManager.metadataCache.asInstanceOf[KRaftMetadataCache].setImage(imageFromTopics(TopicsImage.EMPTY))

    val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicIdPartition.topicId()))
    populateConsolidatedLocalLogAndCheckpointedHwm(
      replicaManager, tp, log, sealOffset, logEndOffset, disklessLeaderEpoch, hw = highWatermark)
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(tp)).thenReturn(disklessLeaderEpoch)
    when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)
    when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic(), tp.partition())).thenReturn(true)
    when(replicaManager.inklessMetadataView().classicPrefixWaitingForUploadSeal(tp)).thenReturn(Some(sealOffset))

    val delta = new TopicsDelta(TopicsImage.EMPTY)
    delta.replay(new TopicRecord().setName(tp.topic()).setTopicId(topicIdPartition.topicId()))
    val partitionRecord = new PartitionRecord()
      .setPartitionId(tp.partition())
      .setTopicId(topicIdPartition.topicId())
      .setReplicas(util.Arrays.asList(leaderId, followerId))
      .setIsr(if (followerInIsr) util.Arrays.asList(leaderId, followerId) else util.Arrays.asList(leaderId))
      .setLeader(leaderId)
      .setLeaderEpoch(disklessLeaderEpoch + 1)
      .setPartitionEpoch(0)
    partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
    partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch))
    delta.replay(partitionRecord)
    replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

    val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
    assertTrue(partition.isLeader)
    assertTrue(partition.isSealed)
    assertEquals(logEndOffset, partition.localLogOrException.logEndOffset)
    partition
  }

  // Makes this broker the phase-1 leader through `applyDelta`, with its log at the seal, so its leader epoch
  // starts at the seal. Returns the image that a later re-seal delta builds on.
  private def setupPhaseOneLeaderAtSeal(replicaManager: ReplicaManager,
                                        topicIdPartition: TopicIdPartition,
                                        followerId: Int,
                                        followerInIsr: Boolean,
                                        sealOffset: Long): (Partition, MetadataImage) = {
    val tp = topicIdPartition.topicPartition()
    val leaderId = replicaManager.config.brokerId
    // ClusterImageFixtures.IMAGE1 registers the follower as alive, which ISR expansion requires.
    replicaManager.metadataCache.asInstanceOf[KRaftMetadataCache].setImage(imageFromTopics(TopicsImage.EMPTY))
    val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicIdPartition.topicId()))
    populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)
    when(replicaManager.inklessMetadataView().isClassicPrefixOnlyOnLocalDisks(tp.topic(), tp.partition())).thenReturn(true)
    when(replicaManager.inklessMetadataView().classicPrefixWaitingForUploadSeal(tp)).thenReturn(Some(sealOffset))

    val delta = new TopicsDelta(TopicsImage.EMPTY)
    delta.replay(new TopicRecord().setName(tp.topic()).setTopicId(topicIdPartition.topicId()))
    val partitionRecord = new PartitionRecord()
      .setPartitionId(tp.partition())
      .setTopicId(topicIdPartition.topicId())
      .setReplicas(util.Arrays.asList(leaderId, followerId))
      .setIsr(if (followerInIsr) util.Arrays.asList(leaderId, followerId) else util.Arrays.asList(leaderId))
      .setLeader(leaderId)
      .setLeaderEpoch(1)
      .setPartitionEpoch(0)
    partitionRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
    delta.replay(partitionRecord)
    val image = imageFromTopics(delta.apply())
    replicaManager.applyDelta(delta, image)

    val partition = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
    assertTrue(partition.isLeader)
    assertTrue(partition.isSealed)
    (partition, image)
  }

  // An operator re-seal writes only the lower seal, so the leader and its epoch stay the same.
  private def lowerPhaseOneSeal(replicaManager: ReplicaManager,
                                topicIdPartition: TopicIdPartition,
                                image: MetadataImage,
                                loweredSeal: Long): Unit = {
    val tp = topicIdPartition.topicPartition()
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(loweredSeal)
    when(replicaManager.inklessMetadataView().classicPrefixWaitingForUploadSeal(tp)).thenReturn(Some(loweredSeal))
    val delta = new TopicsDelta(image.topics())
    val record = new PartitionChangeRecord()
      .setTopicId(topicIdPartition.topicId())
      .setPartitionId(tp.partition())
    record.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(loweredSeal))
    delta.replay(record)
    replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))
  }

  /**
   * Guards the fetch-session rotation order across the diskless handoff.
   *
   * The rotated order the caller passes must survive into the handler -- see this method's javadoc.
   *
   * Eight partitions deliberately: at four or fewer, scala.collection.immutable.Map is Map1..Map4 and
   * preserves insertion order, so a smaller fixture passes against the bug.
   */
  @Test
  def testFetchDisklessMessagesPreservesFetchSessionOrder(): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val topicId = Uuid.randomUuid()
    val replicaManager = createReplicaManager(List("diskless"))
    try {
      val fetchParams = new FetchParams(
        -1, -1L,
        0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty()
      )
      val fetchInfos = (0 until 8).map { p =>
        new TopicIdPartition(topicId, p, "diskless") ->
          new PartitionData(topicId, 0L, 0L, 1024, Optional.empty())
      }

      replicaManager.fetchDisklessMessages(fetchParams, fetchInfos, deferPrefixReads = true).get()

      val captor: ArgumentCaptor[util.Map[TopicIdPartition, PartitionData]] =
        ArgumentCaptor.forClass(classOf[util.Map[TopicIdPartition, PartitionData]])
      verify(fetchHandlerCtor.constructed().get(0)).handle(any(), captor.capture())
      assertEquals(
        fetchInfos.map(_._1).asJava,
        new util.ArrayList[TopicIdPartition](captor.getValue.keySet)
      )
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  private val prefixRateMeter = "ConsolidationDeferredPrefixFetchRate"

  private val prefixTp0 = new TopicIdPartition(Uuid.randomUuid(), 0, "consolidating")
  private val prefixTp1 = new TopicIdPartition(prefixTp0.topicId(), 1, "consolidating")

  private val prefixCrossTierEarliest = 100L
  // Diskless WAL start returned by the control plane in the mapped responses.
  private val prefixWalStart = 500L

  private def prefixResponse(error: Errors, logStartOffset: Long = prefixWalStart): FetchPartitionData =
    new FetchPartitionData(
      error, 900L, logStartOffset, MemoryRecords.EMPTY,
      Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false
    )

  private def consumerParams: FetchParams =
    new FetchParams(-1, -1L, 0L, 1, 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty())

  private def followerParams(replicaId: Int = 2): FetchParams =
    new FetchParams(replicaId, -1L, 0L, 1, 1024, FetchIsolation.LOG_END, Optional.empty())

  private def prefixFetch(tp: TopicIdPartition, offset: Long): (TopicIdPartition, PartitionData) =
    tp -> new PartitionData(tp.topicId(), offset, 0L, 1024, Optional.empty())

  /**
   * Runs `body` with a ReplicaManager whose diskless FetchHandler answers every requested partition from
   * `responses`, in request order. Both partitions of the fixture are diskless; `consolidating` and
   * `remoteStorage` control whether the topic is consolidating and remote-storage enabled.
   */
  private def withPrefixFixture(responses: Map[TopicIdPartition, FetchPartitionData],
                                consolidating: Boolean = true,
                                remoteStorage: Boolean = true,
                                crossTierEarliest: Option[Long] = Some(prefixCrossTierEarliest),
                                controlPlane: Option[ControlPlane] = None)
                               (body: ReplicaManager => Unit): Unit = {
    val fetchHandlerCtor = mockConstruction(classOf[FetchHandler], {
      case (mock, _) =>
        when(mock.handle(any(), any())).thenAnswer { invocation =>
          val requested = invocation.getArgument(1, classOf[util.Map[TopicIdPartition, PartitionData]])
          val answer = new util.LinkedHashMap[TopicIdPartition, FetchPartitionData]()
          requested.keySet().forEach(tp => answer.put(tp, responses(tp)))
          CompletableFuture.completedFuture[util.Map[TopicIdPartition, FetchPartitionData]](answer)
        }
    }: MockedConstruction.MockInitializer[FetchHandler])
    val cache = mock(classOf[CrossTierLogStartCache])
    when(cache.get(any())).thenReturn(crossTierEarliest.map(java.lang.Long.valueOf).orNull)
    val topic = prefixTp0.topic()
    val replicaManager = createReplicaManager(
      List(topic),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = if (consolidating) Set(topic) else Set.empty,
      topicIdMapping = Map(topic -> prefixTp0.topicId()),
      crossTierLogStartCache = Some(cache),
      controlPlane = controlPlane,
    )
    try {
      if (consolidating) {
        when(replicaManager.inklessMetadataView().isRemoteStorageEnabled(topic)).thenReturn(remoteStorage)
        when(replicaManager.inklessMetadataView().isConsolidatingDisklessTopic(topic)).thenReturn(remoteStorage)
      }
      body(replicaManager)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  private def fetchPrefix(replicaManager: ReplicaManager,
                          params: FetchParams,
                          fetches: (TopicIdPartition, PartitionData)*): Seq[(TopicIdPartition, FetchPartitionData)] =
    replicaManager.fetchDisklessMessages(params, fetches, deferPrefixReads = true).get()

  private def prefixErrors(results: Seq[(TopicIdPartition, FetchPartitionData)]): Seq[Errors] = results.map(_._2.error)

  private def disklessFetchResponse(records: Records): FetchPartitionData =
    new FetchPartitionData(Errors.NONE, 900L, prefixWalStart, records,
      Optional.empty(), OptionalLong.empty(), Optional.empty(), OptionalInt.empty(), false)

  private def batchLeaderEpochs(records: Records): Seq[Int] =
    records.batches().asScala.map(_.partitionLeaderEpoch).toSeq

  @Test
  def testDisklessFetchOfSwitchedPartitionCarriesDisklessLeaderEpoch(): Unit = {
    def batch(baseOffset: Long): MemoryRecords =
      TestUtils.records(Seq(new SimpleRecord("value".getBytes)), baseOffset = baseOffset, partitionLeaderEpoch = 0)
    val responses = Map(
      prefixTp0 -> disklessFetchResponse(new ConcatenatedRecords(util.List.of(batch(600L), batch(601L)))),
      prefixTp1 -> disklessFetchResponse(batch(600L)))
    withPrefixFixture(responses) { replicaManager =>
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(prefixTp0.topicPartition())).thenReturn(5)
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(prefixTp1.topicPartition())).thenReturn(5)
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 600L), prefixFetch(prefixTp1, 600L)).toMap
      assertEquals(Seq(5, 5), batchLeaderEpochs(results(prefixTp0).records))
      assertEquals(Seq(5), batchLeaderEpochs(results(prefixTp1).records))
    }
  }

  @Test
  def testDisklessFetchOfPartitionWithoutDisklessLeaderEpochKeepsBatchEpoch(): Unit = {
    val records = TestUtils.records(Seq(new SimpleRecord("value".getBytes)), baseOffset = 600L, partitionLeaderEpoch = 0)
    withPrefixFixture(Map(prefixTp0 -> disklessFetchResponse(records))) { replicaManager =>
      when(replicaManager.inklessMetadataView().getDisklessLeaderEpoch(prefixTp0.topicPartition()))
        .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 600L))
      assertEquals(Seq(0), batchLeaderEpochs(results.head._2.records))
    }
  }

  @Test
  def testDisklessConsumerFetchInPrefixRangeIsNotAvailable(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_NOT_AVAILABLE), prefixErrors(results))
      assertEquals(deferredBefore + 1L, yammerMeterCount(prefixRateMeter))
    }
  }

  // Before the first prune, the control plane answers a fetch below the seal with the batch at the seal.
  @ParameterizedTest
  @CsvSource(Array(
    "-1, 250, 500, 500, true, OFFSET_NOT_AVAILABLE",
    "-1, 250, 250, 500, true, NONE",
    "-1, 600, 600, 500, true, NONE",
    "2, 250, 500, 500, true, NONE",
    "-1, 250, 500, 500, false, NONE",
    "-1, 250, 500, -1, true, NONE"))
  def testDisklessConsumerFetchBelowSealThatSkipsClassicPrefixIsNotAvailable(replicaId: Int,
                                                                              fetchOffset: Long,
                                                                              batchBaseOffset: Long,
                                                                              seal: Long,
                                                                              deferPrefixReads: Boolean,
                                                                              expectedError: Errors): Unit = {
    val records = TestUtils.records(Seq(new SimpleRecord("value".getBytes)), baseOffset = batchBaseOffset)
    withPrefixFixture(Map(prefixTp0 -> disklessFetchResponse(records))) { replicaManager =>
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(prefixTp0.topicPartition())).thenReturn(seal)
      val params = if (replicaId >= 0) followerParams(replicaId) else consumerParams
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val data = replicaManager.fetchDisklessMessages(
        params, Seq(prefixFetch(prefixTp0, fetchOffset)), deferPrefixReads).get().head._2
      assertEquals(expectedError, data.error)
      if (expectedError == Errors.OFFSET_NOT_AVAILABLE) {
        assertEquals(0, data.records.sizeInBytes)
        assertEquals(deferredBefore + 1L, yammerMeterCount(prefixRateMeter))
      } else {
        assertEquals(records.sizeInBytes, data.records.sizeInBytes)
        assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
      }
    }
  }

  @Test
  def testDisklessSupplementFetchInPrefixRangeIsNotDeferred(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val results = replicaManager.fetchDisklessMessages(
        consumerParams, Seq(prefixFetch(prefixTp0, 250L)), deferPrefixReads = false).get()
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
      assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testDisklessPrefixDeferralKeepsOtherResponseFields(): Unit = {
    val original = new FetchPartitionData(
      Errors.OFFSET_OUT_OF_RANGE, 900L, prefixWalStart, MemoryRecords.EMPTY,
      Optional.of(new FetchResponseData.EpochEndOffset().setEpoch(3).setEndOffset(40L)),
      OptionalLong.of(800L), Optional.empty(), OptionalInt.of(7), true
    )
    withPrefixFixture(Map(prefixTp0 -> original)) { replicaManager =>
      val data = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L)).head._2
      assertEquals(Errors.OFFSET_NOT_AVAILABLE, data.error)
      assertEquals(original.highWatermark, data.highWatermark)
      assertEquals(original.logStartOffset, data.logStartOffset)
      assertEquals(original.records, data.records)
      assertEquals(original.divergingEpoch, data.divergingEpoch)
      assertEquals(original.lastStableOffset, data.lastStableOffset)
      assertEquals(original.abortedTransactions, data.abortedTransactions)
      assertEquals(original.preferredReadReplica, data.preferredReadReplica)
      assertEquals(original.isReassignmentFetch, data.isReassignmentFetch)
    }
  }

  @Test
  def testDisklessPrefixDeferralRangeIsInclusiveAtCrossTierEarliestAndExclusiveAtWalStart(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      assertEquals(
        Seq(Errors.OFFSET_NOT_AVAILABLE),
        prefixErrors(fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, prefixCrossTierEarliest))))
      assertEquals(
        Seq(Errors.OFFSET_NOT_AVAILABLE),
        prefixErrors(fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, prefixWalStart - 1))))
      assertEquals(
        Seq(Errors.OFFSET_OUT_OF_RANGE),
        prefixErrors(fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, prefixWalStart))))
    }
  }

  @Test
  def testDisklessConsumerFetchBelowCrossTierEarliestStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, prefixCrossTierEarliest - 1))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testDisklessConsumerFetchWithUnknownCrossTierEarliestIsNotAvailable(): Unit = {
    val cp = mock(classOf[ControlPlane])
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE)),
      crossTierEarliest = None, controlPlane = Some(cp)) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 0L))
      assertEquals(Seq(Errors.OFFSET_NOT_AVAILABLE), prefixErrors(results))
      verify(cp, never()).listOffsets(anyList())
    }
  }

  @Test
  def testDisklessConsumerFetchAtOrAboveWalStartStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, prefixWalStart + 1000L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testDisklessResponseWithUnknownLogStartOffsetStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE, UnifiedLog.UNKNOWN_OFFSET))) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  // Only a consumer resets its position on OFFSET_OUT_OF_RANGE, so a replica fetch keeps it.
  @Test
  def testDisklessFollowerFetchInPrefixRangeStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val results = fetchPrefix(replicaManager, followerParams(), prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testDisklessFutureLocalReplicaFetchInPrefixRangeStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val results = fetchPrefix(replicaManager, followerParams(FetchRequest.FUTURE_LOCAL_REPLICA_ID), prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testNonConsolidatingDisklessConsumerFetchInPrefixRangeStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE)), consolidating = false) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testConsolidatingTopicWithoutRemoteStorageConsumerFetchStaysOutOfRange(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE)), remoteStorage = false) { replicaManager =>
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
    }
  }

  @Test
  def testDisklessPrefixFetchPassesThroughOtherErrors(): Unit = {
    Seq(Errors.NONE, Errors.NOT_LEADER_OR_FOLLOWER, Errors.UNKNOWN_TOPIC_OR_PARTITION,
      Errors.OFFSET_NOT_AVAILABLE, Errors.KAFKA_STORAGE_ERROR).foreach { error =>
      val response = prefixResponse(error)
      withPrefixFixture(Map(prefixTp0 -> response)) { replicaManager =>
        val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L))
        assertEquals(1, results.size, error.toString)
        assertEquals(error, results.head._2.error, error.toString)
        assertSame(response, results.head._2, error.toString)
      }
    }
  }

  @Test
  def testDisklessPrefixFetchMapsOnlyMatchingPartitionAndKeepsOrder(): Unit = {
    val tp2 = new TopicIdPartition(prefixTp0.topicId(), 2, prefixTp0.topic())
    val tp3 = new TopicIdPartition(prefixTp0.topicId(), 3, prefixTp0.topic())
    val tp4 = new TopicIdPartition(prefixTp0.topicId(), 4, prefixTp0.topic())
    val tp5 = new TopicIdPartition(prefixTp0.topicId(), 5, prefixTp0.topic())
    val responses = Map(
      prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE),
      prefixTp1 -> prefixResponse(Errors.NONE),
      tp2 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE),
      tp3 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE),
      tp4 -> prefixResponse(Errors.NOT_LEADER_OR_FOLLOWER),
      tp5 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE)
    )
    withPrefixFixture(responses) { replicaManager =>
      // Rotated order, more than four entries so an unordered Map would show.
      val fetches = Seq(
        prefixFetch(tp5, 250L),    // in prefix range: mapped
        prefixFetch(prefixTp1, 0L),
        prefixFetch(tp3, prefixWalStart + 10L), // above WAL start: stays
        prefixFetch(tp4, 250L),
        prefixFetch(prefixTp0, 250L), // in prefix range: mapped
        prefixFetch(tp2, 1L)       // below cross-tier earliest: stays
      )
      val results = fetchPrefix(replicaManager, consumerParams, fetches.toList: _*)
      assertEquals(fetches.map(_._1), results.map(_._1))
      assertEquals(
        Seq(Errors.OFFSET_NOT_AVAILABLE, Errors.NONE, Errors.OFFSET_OUT_OF_RANGE,
          Errors.NOT_LEADER_OR_FOLLOWER, Errors.OFFSET_NOT_AVAILABLE, Errors.OFFSET_OUT_OF_RANGE),
        prefixErrors(results))
    }
  }

  @Test
  def testDisklessPrefixDeferralHasNoTimeLimit(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      def fetchErrors = prefixErrors(fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L)))

      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val fetches = 20
      (0 until fetches).foreach { _ =>
        time.sleep(30000L)
        assertEquals(Seq(Errors.OFFSET_NOT_AVAILABLE), fetchErrors)
      }
      assertEquals(deferredBefore + fetches, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testDisklessPrefixDeferralCountsEachPartition(): Unit = {
    withPrefixFixture(Map(
      prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE),
      prefixTp1 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE)
    )) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val results = fetchPrefix(replicaManager, consumerParams, prefixFetch(prefixTp0, 250L), prefixFetch(prefixTp1, 250L))
      assertEquals(Seq(Errors.OFFSET_NOT_AVAILABLE, Errors.OFFSET_NOT_AVAILABLE), prefixErrors(results))
      assertEquals(deferredBefore + 2L, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testDisklessFollowerPrefixFetchIsNotCounted(): Unit = {
    withPrefixFixture(Map(prefixTp0 -> prefixResponse(Errors.OFFSET_OUT_OF_RANGE))) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      val results = fetchPrefix(replicaManager, followerParams(), prefixFetch(prefixTp0, 250L))
      assertEquals(Seq(Errors.OFFSET_OUT_OF_RANGE), prefixErrors(results))
      assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
    }
  }

  // Remote-path counterpart of the prefix fixture: the local log starts at remotePrefixLocalLogStart,
  // so a consumer fetch below it reads from RemoteLogManager, which completes with `remoteError`.
  // This is the state of a replica that rebuilds its tier state again: the rebuild has cleared the
  // epoch cache and not yet restored it, so RemoteLogManager.read answers LeaderEpochNotAvailableException.
  private val remotePrefixLocalLogStart = 200L

  private def withRemotePrefixFixture(remoteError: Throwable,
                                      consolidating: Boolean = true,
                                      logStartOffset: Long = prefixCrossTierEarliest)
                                     (body: ReplicaManager => Unit): Unit = {
    val fetchHandlerCtor = mockFetchHandler(Map.empty)
    val remoteLogManager = mock(classOf[RemoteLogManager])
    when(remoteLogManager.asyncRead(any(), any())).thenAnswer { invocation =>
      invocation.getArgument(1, classOf[Consumer[RemoteLogReadResult]])
        .accept(new RemoteLogReadResult(Optional.empty(), Optional.of(remoteError)))
      CompletableFuture.completedFuture[Void](null)
    }
    val topic = disklessTopicPartition.topic()
    val replicaManager = spy(createReplicaManager(
      if (consolidating) List(topic) else List.empty,
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = if (consolidating) Set(topic) else Set.empty,
      topicIdMapping = Map(topic -> disklessTopicPartition.topicId()),
      remoteLogManager = Some(remoteLogManager),
    ))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      stubConsolidatingPartitionWithLogStart(
        replicaManager, disklessTopicPartition, localLeo = 500L, isLeader = false,
        localLogStartOffset = remotePrefixLocalLogStart, localHighWatermark = Some(0L),
        logStartOffset = logStartOffset)
      doAnswer { invocation =>
        val fetches = invocation.getArgument(1, classOf[Seq[(TopicIdPartition, PartitionData)]])
        val params = invocation.getArgument(0, classOf[FetchParams])
        fetches.map { case (tp, partitionData) =>
          val remoteFetch = new RemoteStorageFetchInfo(
            params.maxBytes, true, tp, partitionData, params.isolation)
          tp -> new LogReadResult(
            new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY, false,
              Optional.empty(), Optional.of(remoteFetch)),
            Optional.empty(), 500L, 0L, 500L, 0L, 0L, OptionalLong.empty(), Errors.NONE)
        }
      }.when(replicaManager).readFromLog(any(), any(), any(), any())
      body(replicaManager)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
      fetchHandlerCtor.close()
    }
  }

  private def fetchRemotePrefix(replicaManager: ReplicaManager, offset: Long): FetchPartitionData =
    fetchPartitionAsConsumer(replicaManager, disklessTopicPartition,
      new PartitionData(disklessTopicPartition.topicId(), offset, 0L, 1024, Optional.empty())).assertFired

  @Test
  def testRemoteConsumerFetchInPrefixRangeIsNotAvailable(): Unit = {
    withRemotePrefixFixture(new LeaderEpochNotAvailableException("no epoch for offset")) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      assertEquals(Errors.OFFSET_NOT_AVAILABLE, fetchRemotePrefix(replicaManager, 150L).error)
      assertEquals(deferredBefore + 1L, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testRemotePrefixDeferralRangeIsInclusiveAtLogStart(): Unit = {
    withRemotePrefixFixture(new LeaderEpochNotAvailableException("no epoch for offset")) { replicaManager =>
      assertEquals(Errors.OFFSET_NOT_AVAILABLE, fetchRemotePrefix(replicaManager, prefixCrossTierEarliest).error)
    }
  }

  @Test
  def testRemoteConsumerFetchBelowLogStartStaysOutOfRange(): Unit = {
    withRemotePrefixFixture(new LeaderEpochNotAvailableException("deleted")) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, fetchRemotePrefix(replicaManager, prefixCrossTierEarliest - 1).error)
      assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testRemoteFetchWithKnownEpochAndNoSegmentStaysOutOfRange(): Unit = {
    withRemotePrefixFixture(new OffsetOutOfRangeException("epoch 0 has no remote segment")) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, fetchRemotePrefix(replicaManager, 150L).error)
      assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testRemotePrefixFetchPassesThroughOtherErrors(): Unit = {
    withRemotePrefixFixture(new KafkaStorageException("disk")) { replicaManager =>
      val deferredBefore = yammerMeterCount(prefixRateMeter)
      assertEquals(Errors.KAFKA_STORAGE_ERROR, fetchRemotePrefix(replicaManager, 150L).error)
      assertEquals(deferredBefore, yammerMeterCount(prefixRateMeter))
    }
  }

  @Test
  def testNonConsolidatingRemoteConsumerFetchStaysOutOfRange(): Unit = {
    withRemotePrefixFixture(new LeaderEpochNotAvailableException("no epoch for offset"), consolidating = false) { replicaManager =>
      assertEquals(Errors.OFFSET_OUT_OF_RANGE, fetchRemotePrefix(replicaManager, 150L).error)
    }
  }

  private def mockFetchHandler(disklessResponse: Map[TopicIdPartition, FetchPartitionData]) = {
    // We use constructor mocking here to inject a FetchHandler mock into ReplicaManager,
    // because ReplicaManager internally constructs its own FetchHandler instance and does not
    // provide a way to inject a mock or test double. This approach is not ideal, as it makes
    // the test more brittle and tightly coupled to the implementation details of ReplicaManager.
    // A cleaner alternative would be to refactor ReplicaManager to accept a FetchHandler via
    // constructor or setter injection, which would improve testability and reduce reliance on
    // mocking internals. Consider refactoring in the future if feasible.
    val fetchHandlerCtorMockInitializer: MockedConstruction.MockInitializer[FetchHandler] = {
      case (mock, _) => when(mock.handle(any(), any())).thenReturn(CompletableFuture.completedFuture(disklessResponse.asJava))
    }
    val fetchHandlerCtor = mockConstruction(classOf[FetchHandler], fetchHandlerCtorMockInitializer)
    fetchHandlerCtor
  }

  private def createReplicaManager(
    disklessTopics: Seq[String],
    controlPlane: Option[ControlPlane] = None,
    topicIdMapping: Map[String, Uuid] = Map.empty,
    disklessManagedReplicasEnabled: Boolean = false,
    disklessRemoteStorageConsolidationEnabled: Boolean = false,
    consolidatingDisklessTopics: Set[String] = Set.empty,
    mockReplicaFetcherManager: Option[ReplicaFetcherManager] = None,
    mockReplicaAlterLogDirsManager: Option[ReplicaAlterLogDirsManager] = None,
    inklessSharedStateEnabled: Boolean = true,
    initDisklessLogManager: Option[InitDisklessLogManager] = None,
    delayedFetchPurgatory: Option[DelayedOperationPurgatory[DelayedFetch]] = None,
    defaultLogConfig: Option[LogConfig] = None,
    crossTierLogStartCache: Option[CrossTierLogStartCache] = None,
    logDirFailureChannel: Option[LogDirFailureChannel] = None,
    remoteLogManager: Option[RemoteLogManager] = None
  ): ReplicaManager = {
    val props = TestUtils.createBrokerConfig(1, logDirCount = 2)
    if (disklessManagedReplicasEnabled || disklessRemoteStorageConsolidationEnabled) {
      props.put(ServerConfigs.DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG, "true")
    }
    if (disklessRemoteStorageConsolidationEnabled) {
      props.put(ServerConfigs.DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_CONFIG, "true")
      props.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
      props.put(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, "true")
    }
    props.put(
      ServerConfigs.DISKLESS_MANAGED_REPLICAS_ENABLE_CONFIG,
      (disklessManagedReplicasEnabled || disklessRemoteStorageConsolidationEnabled).toString
    )
    val config = KafkaConfig.fromProps(props)
    // Source remoteStorageSystemEnable from the built broker config so the LogManager tracks
    // whatever the prop wiring above actually set, rather than mirroring the input flag.
    val mockLogMgr = TestUtils.createLogManager(config.logDirs.asScala.map(new File(_)),
      defaultLogConfig.getOrElse(new LogConfig(new Properties())),
      remoteStorageSystemEnable = config.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    val sharedState = mock(classOf[SharedState], Answers.RETURNS_DEEP_STUBS)
    when(sharedState.time()).thenReturn(Time.SYSTEM)
    val inklessConfigMap = new util.HashMap[String, Object]()
    // Disable lagging consumer feature — not relevant for these tests
    inklessConfigMap.put("fetch.lagging.consumer.thread.pool.size", Integer.valueOf(0))
    when(sharedState.config()).thenReturn(new InklessConfig(inklessConfigMap))
    when(sharedState.controlPlane()).thenReturn(controlPlane.getOrElse(mock(classOf[ControlPlane])))
    when(sharedState.maybeLaggingFetchStorage()).thenReturn(Optional.empty())
    crossTierLogStartCache.foreach(cache => when(sharedState.crossTierLogStartCache()).thenReturn(cache))
    val inklessMetadata = mock(classOf[InklessMetadataView])
    when(inklessMetadata.isDisklessTopic(any())).thenReturn(false)
    when(inklessMetadata.getClassicToDisklessStartOffset(any()))
      .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
    when(inklessMetadata.getDisklessLeaderEpoch(any()))
      .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    when(inklessMetadata.getInitialDisklessLeaderEpoch(any()))
      .thenReturn(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH)
    when(inklessMetadata.getLastClassicLeaderEpoch(any()))
      .thenReturn(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH)
    when(inklessMetadata.classicPrefixWaitingForUploadSeal(any())).thenReturn(None)
    when(inklessMetadata.getTopicId(anyString())).thenAnswer{ invocation =>
      val topicName = invocation.getArgument(0, classOf[String])
      topicIdMapping.getOrElse(topicName, Uuid.ZERO_UUID)
    }
    disklessTopics.foreach(t => when(inklessMetadata.isDisklessTopic(t)).thenReturn(true))
    // A consolidating diskless topic is remote-storage enabled by definition
    // (isConsolidatingDisklessTopic == isDiskless && isRemoteStorageEnabled); stub both so the mock
    // stays faithful to that invariant and the reconciler's remote-storage safeguard is not tripped.
    consolidatingDisklessTopics.foreach { t =>
      when(inklessMetadata.isConsolidatingDisklessTopic(t)).thenReturn(true)
      when(inklessMetadata.isRemoteStorageEnabled(t)).thenReturn(true)
    }
    when(sharedState.metadata()).thenReturn(inklessMetadata)

    new ReplicaManager(
      metrics = metrics,
      config = config,
      time = time,
      scheduler = time.scheduler,
      logManager = mockLogMgr,
      quotaManagers = quotaManager,
      metadataCache = new KRaftMetadataCache(config.brokerId, () => KRaftVersion.KRAFT_VERSION_0),
      logDirFailureChannel = logDirFailureChannel.getOrElse(new LogDirFailureChannel(config.logDirs.size)),
      alterPartitionManager = alterPartitionManager,
      remoteLogManager = remoteLogManager,
      inklessSharedState = if (inklessSharedStateEnabled) Some(sharedState) else None,
      inklessMetadataView = Some(inklessMetadata),
      initDisklessLogManager = initDisklessLogManager,
      delayedFetchPurgatoryParam = delayedFetchPurgatory,
    ) {
      override protected def createReplicaFetcherManager(
        metrics: Metrics,
        time: Time,
        quotaManager: ReplicationQuotaManager
      ): ReplicaFetcherManager = {
        mockReplicaFetcherManager.getOrElse(super.createReplicaFetcherManager(metrics, time, quotaManager))
      }

      override protected def createReplicaAlterLogDirsManager(
        quotaManager: ReplicationQuotaManager,
        brokerTopicStats: BrokerTopicStats
      ): ReplicaAlterLogDirsManager = {
        mockReplicaAlterLogDirsManager.getOrElse(super.createReplicaAlterLogDirsManager(quotaManager, brokerTopicStats))
      }
    }
  }

  private def partitionRegistration(leader: Int,
                                    leaderEpoch: Int,
                                    isr: Array[Int],
                                    partitionEpoch: Int,
                                    replicas: Array[Int]): PartitionRegistration = {
    new PartitionRegistration.Builder()
      .setLeader(leader)
      .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
      .setLeaderEpoch(leaderEpoch)
      .setIsr(isr)
      .setPartitionEpoch(partitionEpoch)
      .setReplicas(replicas)
      .setDirectories(DirectoryId.unassignedArray(replicas.length))
      .build()
  }

  private def createLeaderDelta(
    topicId: Uuid,
    partition: TopicPartition,
    leaderId: Integer,
    replicas: util.List[Integer],
    isr: util.List[Integer],
    leaderEpoch: Int = 0): TopicsDelta = {
    val delta = new TopicsDelta(TopicsImage.EMPTY)
    val effectiveReplicas = Option(replicas).getOrElse(java.util.List.of(leaderId))
    val effectiveIsr = Option(isr).getOrElse(java.util.List.of(leaderId))

    delta.replay(new TopicRecord()
      .setName(partition.topic)
      .setTopicId(topicId)
    )

    delta.replay(new PartitionRecord()
      .setPartitionId(partition.partition)
      .setTopicId(topicId)
      .setReplicas(effectiveReplicas)
      .setIsr(effectiveIsr)
      .setLeader(leaderId)
      .setLeaderEpoch(leaderEpoch)
      .setPartitionEpoch(0)
    )

    delta
  }

  private def createFollowerDelta(
    topicId: Uuid,
    partition: TopicPartition,
    followerId: Int,
    leaderId: Int,
    leaderEpoch: Int = 0): TopicsDelta = {
    val delta = new TopicsDelta(TopicsImage.EMPTY)

    delta.replay(new TopicRecord()
      .setName(partition.topic)
      .setTopicId(topicId)
    )

    delta.replay(new PartitionRecord()
      .setPartitionId(partition.partition)
      .setTopicId(topicId)
      .setReplicas(util.Arrays.asList(followerId, leaderId))
      .setIsr(util.Arrays.asList(followerId, leaderId))
      .setLeader(leaderId)
      .setLeaderEpoch(leaderEpoch)
      .setPartitionEpoch(0)
    )

    delta
  }

  private def imageFromTopics(topicsImage: TopicsImage): MetadataImage = {
    val featuresImageLatest = new FeaturesImage(
      Collections.emptyMap(),
      MetadataVersion.latestProduction())
    new MetadataImage(
      new MetadataProvenance(100L, 10, 1000L, true),
      featuresImageLatest,
      ClusterImageFixtures.IMAGE1,
      topicsImage,
      ConfigurationsImage.EMPTY,
      ClientQuotasImage.EMPTY,
      ProducerIdsImage.EMPTY,
      AclsImage.EMPTY,
      ScramImage.EMPTY,
      DelegationTokenImage.EMPTY
    )
  }

  // --- Helpers for hybrid/switched partition fetch tests ---

  private val switchedTopic = "test-topic"
  private val switchedTopicId = Uuid.fromString("YK2ed2GaTH2JpgzUaJ8tgg")

  private def setupReplicaManagerWithMockedPurgatories(
    aliveBrokerIds: Seq[Int],
    mockTimer: MockTimer = new MockTimer(time),
    fetchPurgatory: Option[DelayedOperationPurgatory[DelayedFetch]] = None
  ): ReplicaManager = {
    val props = TestUtils.createBrokerConfig(0)
    val path1 = TestUtils.tempRelativeDir("data").getAbsolutePath
    val path2 = TestUtils.tempRelativeDir("data2").getAbsolutePath
    props.put("log.dirs", path1 + "," + path2)
    val config = KafkaConfig.fromProps(props)
    val mockLogMgr = TestUtils.createLogManager(config.logDirs.asScala.map(new File(_)), new LogConfig(new Properties()))
    val aliveBrokers = aliveBrokerIds.map(brokerId => new Node(brokerId, s"host$brokerId", brokerId))

    val metadataCache: KRaftMetadataCache = mock(classOf[KRaftMetadataCache])
    when(metadataCache.topicConfig(anyString())).thenReturn(new Properties())
    when(metadataCache.currentImage()).thenReturn(MetadataImage.EMPTY)
    when(metadataCache.topicIdsToNames()).thenReturn(Map(switchedTopicId -> switchedTopic).asJava)
    when(metadataCache.metadataVersion()).thenReturn(MetadataVersion.MINIMUM_VERSION)
    when(metadataCache.hasAliveBroker(anyInt)).thenAnswer { invocation =>
      aliveBrokers.map(_.id()).contains(invocation.getArgument(0).asInstanceOf[Int])
    }
    when(metadataCache.getAliveBrokerNode(anyInt, any[ListenerName])).thenAnswer { invocation =>
      Optional.of(aliveBrokers.find(_.id == invocation.getArgument(0).asInstanceOf[Integer]).get)
    }
    when(metadataCache.getAliveBrokerNodes(any[ListenerName])).thenReturn(aliveBrokers.asJava)
    when(metadataCache.getAliveBrokerEpoch(1)).thenReturn(util.Optional.of(0L))
    when(metadataCache.contains(new TopicPartition(switchedTopic, 0))).thenReturn(true)

    val timer = mockTimer
    val mockProducePurgatory = new DelayedOperationPurgatory[DelayedProduce]("Produce", timer, 0, false)
    val mockFetchPurgatory = fetchPurgatory.getOrElse(
      new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false))
    val mockDeleteRecordsPurgatory = new DelayedOperationPurgatory[DelayedDeleteRecords]("DeleteRecords", timer, 0, false)
    val mockDelayedRemoteFetchPurgatory = new DelayedOperationPurgatory[DelayedRemoteFetch]("DelayedRemoteFetch", timer, 0, false)
    val mockDelayedRemoteListOffsetsPurgatory = new DelayedOperationPurgatory[DelayedRemoteListOffsets]("RemoteListOffsets", timer, 0, false)
    val mockDelayedShareFetchPurgatory = new DelayedOperationPurgatory[DelayedShareFetch]("ShareFetch", timer, 0, false)

    KafkaRequestHandler.setBypassThreadCheck(true)

    new ReplicaManager(
      metrics = metrics,
      config = config,
      time = time,
      scheduler = new MockScheduler(time),
      logManager = mockLogMgr,
      quotaManagers = quotaManager,
      metadataCache = metadataCache,
      logDirFailureChannel = new LogDirFailureChannel(config.logDirs.size),
      alterPartitionManager = alterPartitionManager,
      brokerTopicStats = new BrokerTopicStats(false),
      delayedProducePurgatoryParam = Some(mockProducePurgatory),
      delayedFetchPurgatoryParam = Some(mockFetchPurgatory),
      delayedDeleteRecordsPurgatoryParam = Some(mockDeleteRecordsPurgatory),
      delayedRemoteFetchPurgatoryParam = Some(mockDelayedRemoteFetchPurgatory),
      delayedRemoteListOffsetsPurgatoryParam = Some(mockDelayedRemoteListOffsetsPurgatory),
      delayedShareFetchPurgatoryParam = Some(mockDelayedShareFetchPurgatory),
    )
  }

  private class CallbackResult[T] {
    private var value: Option[T] = None

    def assertFired: T = {
      assertTrue(hasFired, "Callback has not been fired")
      value.get
    }

    def hasFired: Boolean = value.isDefined

    def fire(value: T): Unit = {
      this.value = Some(value)
    }
  }

  private def fetchPartitionAsConsumer(
    replicaManager: ReplicaManager,
    partition: TopicIdPartition,
    partitionData: PartitionData,
  ): CallbackResult[FetchPartitionData] = {
    val result = new CallbackResult[FetchPartitionData]()
    def fetchCallback(responseStatus: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      assertEquals(1, responseStatus.size)
      result.fire(responseStatus.head._2)
    }
    val params = new FetchParams(FetchRequest.ORDINARY_CONSUMER_ID, 1, 0L, 1, 1024 * 1024, FetchIsolation.HIGH_WATERMARK, Optional.empty())
    replicaManager.fetchMessages(params, Seq(partition -> partitionData), QuotaFactory.UNBOUNDED_QUOTA, fetchCallback)
    result
  }

  private def fetchPartitionAsFollower(
    replicaManager: ReplicaManager,
    partition: TopicIdPartition,
    partitionData: PartitionData,
    replicaId: Int,
  ): CallbackResult[FetchPartitionData] = {
    val result = new CallbackResult[FetchPartitionData]()
    def fetchCallback(responseStatus: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      assertEquals(1, responseStatus.size)
      result.fire(responseStatus.head._2)
    }
    val params = new FetchParams(replicaId, 1, 0L, 1, 1024 * 1024, FetchIsolation.LOG_END, Optional.empty())
    replicaManager.fetchMessages(params, Seq(partition -> partitionData), QuotaFactory.UNBOUNDED_QUOTA, fetchCallback)
    result
  }

  @Test
  def testFetchFollowerAllowedForOlderClientsOnHybridDisklessPartition(): Unit = {
    val replicaManager = spy(setupReplicaManagerWithMockedPurgatories(aliveBrokerIds = Seq(0, 1)))

    try {
      val tp0 = new TopicPartition(switchedTopic, 0)
      val tidp0 = new TopicIdPartition(switchedTopicId, tp0)
      val offsetCheckpoints = new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava)
      replicaManager.createPartition(tp0).createLogIfNotExists(isNew = false, isFutureReplica = false, offsetCheckpoints, None)

      val followerDelta = createFollowerDelta(switchedTopicId, tp0, 0, 1)
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      // Mark this partition as switched from classic to diskless (classicToDisklessStartOffset >= 0).
      doReturn(true).when(replicaManager).isPartitionSwitchedFromClassicToDiskless(tidp0)

      // Consumer fetch with empty ClientMetadata (older FETCH versions, no rackId) targeting
      // a non-leader broker. Without the override this would fail with NOT_LEADER_OR_FOLLOWER;
      // switched partitions allow any in-sync replica to serve the classic portion of the log.
      val partitionData = new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 100, Optional.of(0))
      val fetchResult = fetchPartitionAsConsumer(replicaManager, tidp0, partitionData)
      assertEquals(Errors.NONE, fetchResult.assertFired.error)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  // DelayedFetch.tryComplete takes the offset snapshot with params.fetchOnlyLeader, which is true for
  // a consumer that sends no clientMetadata. On the non-leader replica the transformer advertises,
  // that throws NotLeaderOrFollowerException and force-completes the request as case A, so the
  // consumer gets an immediate empty response and re-polls instead of waiting out fetch.max.wait.ms.
  @Test
  def testParkedOlderClientFetchOnHybridDisklessPartitionWaitsOnNonLeaderReplica(): Unit = {
    val timer = new MockTimer(time)
    val fetchPurgatory = new DelayedOperationPurgatory[DelayedFetch]("Fetch", timer, 0, false)
    val replicaManager = spy(setupReplicaManagerWithMockedPurgatories(
      aliveBrokerIds = Seq(0, 1), mockTimer = timer, fetchPurgatory = Some(fetchPurgatory)))

    try {
      val tp0 = new TopicPartition(switchedTopic, 0)
      val tidp0 = new TopicIdPartition(switchedTopicId, tp0)
      val offsetCheckpoints = new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava)
      replicaManager.createPartition(tp0).createLogIfNotExists(isNew = false, isFutureReplica = false, offsetCheckpoints, None)

      val followerDelta = createFollowerDelta(switchedTopicId, tp0, 0, 1)
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      doReturn(true).when(replicaManager).isPartitionSwitchedFromClassicToDiskless(tidp0)

      // minBytes above what the empty local log can serve, and a non-zero maxWait, so the request parks.
      val result = new CallbackResult[FetchPartitionData]()
      val params = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, 1, 1000L, 1024, 1024 * 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty())
      val partitionData = new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 100, Optional.of(0))
      replicaManager.fetchMessages(params, Seq(tidp0 -> partitionData), QuotaFactory.UNBOUNDED_QUOTA,
        responseStatus => result.fire(responseStatus.head._2))

      // Parked, not dropped: the request is in the purgatory and answers when its wait expires.
      assertEquals(1, fetchPurgatory.watched(),
        "A parked older-client fetch must be watched on a non-leader replica, not force-completed as case A")
      assertFalse(result.hasFired)

      timer.advanceClock(1001L)
      assertEquals(Errors.NONE, result.assertFired.error)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testShareFetchKeepsLeaderOnlyOnHybridDisklessPartition(): Unit = {
    val replicaManager = spy(createReplicaManager(
      List(disklessTopicPartition.topic()),
      disklessManagedReplicasEnabled = true,
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(disklessTopicPartition.topic())))
    try {
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(disklessTopicPartition.topicPartition()))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      // Share fetch sets CONSUMER_REPLICA_ID, so only the shareFetchRequest flag separates it from an
      // older consumer once clientMetadata is absent.
      val shareParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty(), true)
      val consumerParams = new FetchParams(
        FetchRequest.ORDINARY_CONSUMER_ID, -1L, 0L, 1, 1024,
        FetchIsolation.HIGH_WATERMARK, Optional.empty())

      assertFalse(replicaManager.allowsOlderConsumerReplicaRead(disklessTopicPartition, shareParams))
      assertTrue(replicaManager.allowsOlderConsumerReplicaRead(disklessTopicPartition, consumerParams))
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testFetchFromFollowerStillRequiresLeaderOnSwitchedPartition(): Unit = {
    // Regression test: the switched-partition override must NOT relax leader-only for
    // broker-to-broker follower replication.
    val replicaManager = spy(setupReplicaManagerWithMockedPurgatories(aliveBrokerIds = Seq(0, 1)))

    try {
      val tp0 = new TopicPartition(switchedTopic, 0)
      val tidp0 = new TopicIdPartition(switchedTopicId, tp0)
      val offsetCheckpoints = new LazyOffsetCheckpoints(replicaManager.highWatermarkCheckpoints.asJava)
      replicaManager.createPartition(tp0).createLogIfNotExists(isNew = false, isFutureReplica = false, offsetCheckpoints, None)

      val followerDelta = createFollowerDelta(switchedTopicId, tp0, 0, 1)
      val followerImage = imageFromTopics(followerDelta.apply())
      replicaManager.applyDelta(followerDelta, followerImage)

      // Even if the partition is marked as switched, follower fetches must keep failing.
      doReturn(true).when(replicaManager).isPartitionSwitchedFromClassicToDiskless(tidp0)

      val partitionData = new FetchRequest.PartitionData(Uuid.ZERO_UUID, 0L, 0L, 100, Optional.of(0))
      val fetchResult = fetchPartitionAsFollower(replicaManager, tidp0, partitionData, replicaId = 1)
      assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, fetchResult.assertFired.error)
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaReconcilesCommittedSealOffsetWithOnlySealOffsetChange(): Unit = {
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    // Truncation of a switched partition must run for non-consolidating diskless topics too,
    // so consolidation is intentionally left disabled here.
    val replicaManager = spy(createReplicaManager(
      Seq(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 13L, hw = sealOffset)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      val pendingDelta = new TopicsDelta(TopicsImage.EMPTY)
      pendingDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val pendingRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, leaderId))
        .setIsr(util.Arrays.asList(brokerId, leaderId))
        .setLeader(leaderId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      pendingRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(
          PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
      pendingDelta.replay(pendingRecord)

      val pendingImage = imageFromTopics(pendingDelta.apply())
      replicaManager.applyDelta(pendingDelta, pendingImage)

      clearInvocations(mockFetcherManager)
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      val sealDelta = new TopicsDelta(pendingImage.topics())
      val sealRecord = new PartitionChangeRecord()
        .setTopicId(topicId)
        .setPartitionId(0)
      sealRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
      sealDelta.replay(sealRecord)

      val localChanges = sealDelta.localChanges(brokerId)
      assertTrue(localChanges.leaders.isEmpty)
      assertTrue(localChanges.followers.containsKey(tp))

      replicaManager.applyDelta(sealDelta, imageFromTopics(sealDelta.apply()))

      // The committed seal truncates the stale local tail (LEO 13 -> seal 10). Stopping the
      // now-caught-up classic fetcher is the ReplicaFetcherThread's self-eviction job, so the
      // metadata-only seal commit itself must not touch the fetcher manager.
      assertEquals(sealOffset, replicaManager.localLogOrException(tp).logEndOffset)
      verify(mockFetcherManager, never()).removeFetcherForPartitions(any())
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaTruncatesNonConsolidatingTailWhenSealAlreadyCommittedInBaseImage(): Unit = {
    // Non-consolidating switched replicas never own offsets at or above the seal locally, even if
    // this broker first observes the partition after the seal has already been committed.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val leaderId = 2
    val sealOffset = 10L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val replicaManager = spy(createReplicaManager(
      Seq(topicName),
      mockReplicaFetcherManager = Some(mockFetcherManager)
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = 13L, hw = sealOffset)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)

      // First delta already carries a committed seal (>= 0). This still truncates because the
      // partition is not consolidating, so the local suffix cannot be valid diskless materialization.
      val committedDelta = new TopicsDelta(TopicsImage.EMPTY)
      committedDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val committedRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, leaderId))
        .setIsr(util.Arrays.asList(brokerId, leaderId))
        .setLeader(leaderId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      committedRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
      committedDelta.replay(committedRecord)

      val committedImage = imageFromTopics(committedDelta.apply())
      replicaManager.applyDelta(committedDelta, committedImage)

      assertEquals(sealOffset, replicaManager.localLogOrException(tp).logEndOffset,
        "Non-consolidating switched replicas must drop local records at or beyond the seal")

      clearInvocations(mockFetcherManager)

      // A later metadata-only change that leaves the seal unchanged at 10. An empty
      // PartitionChangeRecord still bumps the partition epoch (PartitionRegistration.merge), so
      // the partition is re-processed as a follower, but truncation is now a no-op.
      val laterDelta = new TopicsDelta(committedImage.topics())
      laterDelta.replay(new PartitionChangeRecord()
        .setTopicId(topicId)
        .setPartitionId(0))

      val localChanges = laterDelta.localChanges(brokerId)
      assertTrue(localChanges.followers.containsKey(tp))

      replicaManager.applyDelta(laterDelta, imageFromTopics(laterDelta.apply()))

      assertEquals(sealOffset, replicaManager.localLogOrException(tp).logEndOffset)
      verify(mockFetcherManager, never()).removeFetcherForPartitions(any())
      verify(mockFetcherManager, never()).addFetcherForPartitions(any())
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaFencesLeaderWithLocalLogBelowCommittedSeal(): Unit = {
    // Corruption-detection branch of maybeReconcileSwitchedLeader: the switch is committed
    // (PENDING -> seal) while this broker is the leader, but the local log ends below the seal.
    // This is unreachable in normal operation (unclean leader election is not supported by the
    // diskless switch). Reaching here therefore means the leader's classic prefix has a hole in
    // (LEO, seal), i.e. local log corruption, so the partition must be fenced offline.
    val topicName = "switched-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L
    val localLeo = 5L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    // disklessManagedReplicasEnabled and a present InitDisklessLogManager are both required so the
    // active classic-to-diskless switch branch runs for the leader (it bails out early otherwise),
    // letting the seal-commit delta reach maybeReconcileSwitchedLeader. The seal is committed
    // (>= 0, not PENDING), so the manager is never actually invoked here and a mock suffices.
    val replicaManager = spy(createReplicaManager(
      Seq(topicName),
      disklessManagedReplicasEnabled = true,
      mockReplicaFetcherManager = Some(mockFetcherManager),
      initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager]))
    ))
    try {
      val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
      populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = localLeo, hw = localLeo)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

      // Bring the partition online as a sealed leader with the switch still PENDING.
      val pendingDelta = new TopicsDelta(TopicsImage.EMPTY)
      pendingDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
      val pendingRecord = new PartitionRecord()
        .setPartitionId(0)
        .setTopicId(topicId)
        .setReplicas(util.Arrays.asList(brokerId, otherReplica))
        .setIsr(util.Arrays.asList(brokerId, otherReplica))
        .setLeader(brokerId)
        .setLeaderEpoch(0)
        .setPartitionEpoch(0)
      pendingRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(
          PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
      pendingDelta.replay(pendingRecord)

      val pendingImage = imageFromTopics(pendingDelta.apply())
      replicaManager.applyDelta(pendingDelta, pendingImage)

      val leaderBefore = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
      assertTrue(leaderBefore.isLeader, "Partition should be the leader before the seal commit")
      assertEquals(localLeo, replicaManager.localLogOrException(tp).logEndOffset)

      // Commit the seal at an offset above the leader's local LEO.
      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
      val sealDelta = new TopicsDelta(pendingImage.topics())
      val sealRecord = new PartitionChangeRecord()
        .setTopicId(topicId)
        .setPartitionId(0)
      sealRecord.unknownTaggedFields().add(
        InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
      sealDelta.replay(sealRecord)

      val localChanges = sealDelta.localChanges(brokerId)
      assertTrue(localChanges.leaders.containsKey(tp))

      replicaManager.applyDelta(sealDelta, imageFromTopics(sealDelta.apply()))

      // The leader's local log is below the committed seal (a hole in the classic prefix), which
      // can only be corruption, so the partition is fenced offline rather than left to serve it.
      val partition = replicaManager.getPartition(tp)
      assertTrue(partition.isInstanceOf[HostedPartition.Offline[Partition]],
        s"Leader below the committed seal must be fenced offline, but was $partition")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testApplyDeltaDoesNotFenceConsolidatingLeaderBelowSealWhenRemoteEnabled(): Unit = {
    // A consolidating diskless leader whose local classic prefix [0, seal) was lost (full
    // local-storage wipe / DR) but lives in the remote tier must stay online and let the
    // ConsolidationReconciler arm consolidation at the current LEO to rebuild from remote,
    // rather than being fenced offline.
    val topicName = "switched-consolidating-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L
    val localLeo = 5L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      // disklessRemoteStorageConsolidationEnabled + consolidatingDisklessTopics mark the topic as
      // consolidating, so applyLocalLeadersDelta routes both deltas through the new-partition
      // consolidating branch (makeLeader + arm consolidation), not the classic switch branch.
      // defaultLogConfig with remoteLogStorageEnable=true makes log.remoteLogEnabled() true so the
      // recovery branch (not the fence) fires.
      val replicaManager = spy(createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = true)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      ))
      try {
        val pendingImage = applyPendingSwitchDelta(replicaManager, topicName, topicId, tp, brokerId, otherReplica, localLeo)
        assertTrue(replicaManager.localLogOrException(tp).remoteLogEnabled(),
          "Test log must have remote storage enabled for the recovery branch to fire")
        commitSealDelta(replicaManager, pendingImage, topicId, tp, brokerId, sealOffset,
          classicPrefixInRemoteStorage = true)

        // The leader is below the committed seal, but the classic prefix is recoverable from the
        // remote tier, so the partition stays online for the ConsolidationReconciler to rebuild.
        val partition = replicaManager.getPartition(tp)
        assertTrue(partition.isInstanceOf[HostedPartition.Online[Partition]],
          s"Consolidating leader below the seal with remote enabled must stay online for remote " +
            s"rebuild, but was $partition")

        // Consolidation was armed at the current LEO so the first fetch lands below the diskless
        // WAL start and triggers the rebuild via OFFSET_MOVED_TO_TIERED_STORAGE. (The PENDING delta
        // also calls addFetcherForPartitions with an empty map -- the reconciler Retries while the
        // seal is still pending -- so match the specific armed call rather than counting invocations.)
        val mockCfm = consolidationCtor.constructed().get(0)
        verify(mockCfm, atLeastOnce()).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = 0,
            initOffset = localLeo
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testApplyDeltaFencesConsolidatingLeaderBelowSealWhenRemoteDisabled(): Unit = {
    // Third cell of the 2x2: a consolidating diskless topic whose per-log remoteLogEnabled() is
    // false. There is no remote copy to rebuild the classic prefix from, so a leader below the
    // seal must still be fenced offline. Guards the log.remoteLogEnabled() conjunct in
    // maybeReconcileSwitchedLeader: dropping it would turn this into an always-skip for
    // consolidating topics and no existing test would catch it.
    val topicName = "switched-consolidating-remote-disabled-topic"
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition(topicName, 0)
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L
    val localLeo = 5L

    val mockFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockFetcherManager.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mockCfm, _) =>
        when(mockCfm.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      // Consolidating topic, but the per-log remote storage flag is false, so log.remoteLogEnabled()
      // is false even though the broker-level remote-storage-system flag is on.
      val replicaManager = spy(createReplicaManager(
        Seq(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockFetcherManager),
        defaultLogConfig = Some(createLogConfig(remoteLogStorageEnable = false)),
        initDisklessLogManager = Some(mock(classOf[InitDisklessLogManager])),
      ))
      try {
        val pendingImage = applyPendingSwitchDelta(replicaManager, topicName, topicId, tp, brokerId, otherReplica, localLeo)
        assertFalse(replicaManager.localLogOrException(tp).remoteLogEnabled(),
          "Test log must have remote storage disabled for the fence branch to fire")
        commitSealDelta(replicaManager, pendingImage, topicId, tp, brokerId, sealOffset)

        // No remote copy to rebuild from, so the leader below the seal is fenced offline.
        val partition = replicaManager.getPartition(tp)
        assertTrue(partition.isInstanceOf[HostedPartition.Offline[Partition]],
          s"Consolidating leader below the seal with remote disabled must be fenced offline, " +
            s"but was $partition")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  /**
   * Populates the local log to localLeo, then applies a PENDING classic-to-consolidated switch
   * delta so the partition comes online as the leader with the seal still uncommitted. Returns the
   * resulting metadata image for the caller to base the seal-commit delta on (see commitSealDelta).
   */
  private def applyPendingSwitchDelta(
      replicaManager: ReplicaManager,
      topicName: String, topicId: Uuid, tp: TopicPartition,
      brokerId: Int, otherReplica: Int, localLeo: Long): MetadataImage = {
    val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
    populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = localLeo, hw = localLeo)

    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
      .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

    val pendingDelta = new TopicsDelta(TopicsImage.EMPTY)
    pendingDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
    val pendingRecord = new PartitionRecord()
      .setPartitionId(tp.partition)
      .setTopicId(topicId)
      .setReplicas(util.Arrays.asList(brokerId, otherReplica))
      .setIsr(util.Arrays.asList(brokerId, otherReplica))
      .setLeader(brokerId)
      .setLeaderEpoch(0)
      .setPartitionEpoch(0)
    pendingRecord.unknownTaggedFields().add(
      InitDisklessLogFields.encodeClassicToDisklessStartOffset(
        PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
    pendingDelta.replay(pendingRecord)

    val pendingImage = imageFromTopics(pendingDelta.apply())
    replicaManager.applyDelta(pendingDelta, pendingImage)

    val leaderBefore = replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
    assertTrue(leaderBefore.isLeader, "Partition should be the leader before the seal commit")
    assertEquals(localLeo, replicaManager.localLogOrException(tp).logEndOffset)
    pendingImage
  }

  /**
   * Commits the classic-to-consolidated seal at sealOffset via a partition-change delta, modeling
   * the controller fixing classicToDisklessStartOffset above the leader's local LEO.
   */
  private def commitSealDelta(
      replicaManager: ReplicaManager, pendingImage: MetadataImage,
      topicId: Uuid, tp: TopicPartition, brokerId: Int, sealOffset: Long,
      classicPrefixInRemoteStorage: Boolean = false): MetadataImage = {
    when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
    when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(!classicPrefixInRemoteStorage)
    when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(classicPrefixInRemoteStorage)
    val sealDelta = new TopicsDelta(pendingImage.topics())
    val sealRecord = new PartitionChangeRecord()
      .setTopicId(topicId)
      .setPartitionId(tp.partition)
    sealRecord.unknownTaggedFields().add(
      InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
    if (classicPrefixInRemoteStorage)
      sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
    sealDelta.replay(sealRecord)

    val localChanges = sealDelta.localChanges(brokerId)
    assertTrue(localChanges.leaders.containsKey(tp))
    val sealImage = imageFromTopics(sealDelta.apply())
    replicaManager.applyDelta(sealDelta, sealImage)
    sealImage
  }

  /**
   * Commits classicPrefixInRemoteStorage via a partition-change delta. Like the controller, it sets the
   * leader field, so the commit bumps the leader epoch.
   */
  private def commitClassicPrefixFlagDelta(
      replicaManager: ReplicaManager, sealImage: MetadataImage,
      topicId: Uuid, tp: TopicPartition, leaderId: Int): MetadataImage = {
    when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(false)
    when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
    val flagDelta = new TopicsDelta(sealImage.topics())
    val flagRecord = new PartitionChangeRecord()
      .setTopicId(topicId)
      .setPartitionId(tp.partition)
      .setLeader(leaderId)
    flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
    flagDelta.replay(flagRecord)
    val flagImage = imageFromTopics(flagDelta.apply())
    replicaManager.applyDelta(flagDelta, flagImage)
    flagImage
  }

  @Test
  def testSwitchedConsolidatingFollowerBelowSealStaysOnClassicFetcher(): Unit = {
    // A switched consolidating follower whose local log is still below the committed seal must
    // keep replicating the classic prefix via the classic ReplicaFetcher (which self-evicts and
    // hands off to consolidation once it reaches the seal). It must NOT be routed straight to the
    // consolidation fetcher, otherwise the reconciler would Retry it and, since a follower's only
    // catch-up path is the classic fetcher, it would be stranded without ever reaching the seal.
    val consolidatingTopic = disklessTopicPartition.topic()
    val tp = disklessTopicPartition.topicPartition()

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    val mockReplicaFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockReplicaFetcherManager.removeFetcherForPartitions(any()))
      .thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    try {
      val replicaManager = createReplicaManager(
        List(consolidatingTopic),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(consolidatingTopic),
        mockReplicaFetcherManager = Some(mockReplicaFetcherManager),
      )
      try {
        val mockCfm = consolidationCtor.constructed().get(0)
        // Seal committed at 100, but the freshly created follower log is empty (LEO 0 < seal).
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(100L)
        val delta = createFollowerDelta(
          disklessTopicPartition.topicId,
          tp,
          followerId = 1,
          leaderId = 2,
        )
        replicaManager.applyDelta(delta, imageFromTopics(delta.apply()))

        // Routed to the classic fetcher path (removed/re-added there), not to consolidation.
        verify(mockReplicaFetcherManager).removeFetcherForPartitions(Set(tp))
        verify(mockCfm, never()).addFetcherForPartitions(any())
      } finally {
        replicaManager.shutdown(checkpointHW = false)
        verify(consolidationCtor.constructed().get(0)).shutdown()
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testDisklessSwitchedReplicasOutsideIsrCount(): Unit = {
    val topic = "consolidating-topic"
    val topicPartition = new TopicPartition(topic, 0)
    val replicaManager = createReplicaManager(
      disklessTopics = List(topic),
      disklessRemoteStorageConsolidationEnabled = true,
      consolidatingDisklessTopics = Set(topic),
    )
    try {
      val log = mock(classOf[UnifiedLog])
      val partition = mock(classOf[Partition])
      when(partition.topic).thenReturn(topic)
      when(partition.topicPartition).thenReturn(topicPartition)
      when(partition.log).thenReturn(Some(log))
      replicaManager.addOnlinePartition(topicPartition, partition)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
      when(replicaManager.inklessMetadataView().isReplicaInIsr(topicPartition, 1)).thenReturn(false)

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicPartition))
        .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
      assertEquals(0, replicaManager.disklessSwitchedReplicasOutsideIsrCount,
        "a pending switch has no committed seal for ISR recovery")

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicPartition)).thenReturn(100L)
      when(log.logEndOffset).thenReturn(99L)
      assertEquals(0, replicaManager.disklessSwitchedReplicasOutsideIsrCount,
        "a replica below the seal is still catching up")

      when(log.logEndOffset).thenReturn(100L)
      assertEquals(1, replicaManager.disklessSwitchedReplicasOutsideIsrCount,
        "a replica at the seal and outside ISR is awaiting readmission")

      when(replicaManager.inklessMetadataView().isReplicaInIsr(topicPartition, 1)).thenReturn(true)
      assertEquals(0, replicaManager.disklessSwitchedReplicasOutsideIsrCount,
        "ISR admission ends the recovery wait")

      when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(topicPartition))
        .thenReturn(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
      when(replicaManager.inklessMetadataView().isReplicaInIsr(topicPartition, 1)).thenReturn(false)
      assertEquals(0, replicaManager.disklessSwitchedReplicasOutsideIsrCount,
        "born-diskless replicas do not have a classic-prefix recovery wait")
    } finally {
      replicaManager.shutdown(checkpointHW = false)
    }
  }

  @Test
  def testUrpMetricsExcludeConsolidatingDisklessTopicsAcrossStates(): Unit = {
    val consolidatingTopic = "consolidating-topic"
    val classicTopic = "classic-topic"
    val consolidatingTopicId = Uuid.randomUuid()
    val classicTopicId = Uuid.randomUuid()

    val logProps = new Properties()
    logProps.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = createReplicaManager(
        disklessTopics = List(consolidatingTopic),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(consolidatingTopic),
        topicIdMapping = Map(consolidatingTopic -> consolidatingTopicId, classicTopic -> classicTopicId),
        defaultLogConfig = Some(new LogConfig(logProps)),
      )
      try {
        // --- State 1: ISR=[1,2,3] (healthy for min.isr=2, RF=3) ---
        // Under-replicated: no (ISR == RF)
        // At min ISR: no (3 != 2)
        // Under min ISR: no (3 > 2)
        val initialDelta = new TopicsDelta(TopicsImage.EMPTY)
        initialDelta.replay(new TopicRecord().setName(consolidatingTopic).setTopicId(consolidatingTopicId))
        initialDelta.replay(new PartitionRecord()
          .setPartitionId(0).setTopicId(consolidatingTopicId)
          .setReplicas(java.util.List.of(1, 2, 3)).setIsr(java.util.List.of(1, 2, 3))
          .setLeader(1).setLeaderEpoch(0).setPartitionEpoch(0))
        initialDelta.replay(new TopicRecord().setName(classicTopic).setTopicId(classicTopicId))
        initialDelta.replay(new PartitionRecord()
          .setPartitionId(0).setTopicId(classicTopicId)
          .setReplicas(java.util.List.of(1, 2, 3)).setIsr(java.util.List.of(1, 2, 3))
          .setLeader(1).setLeaderEpoch(0).setPartitionEpoch(0))

        val initialImage = imageFromTopics(initialDelta.apply())
        replicaManager.applyDelta(initialDelta, initialImage)

        assertEquals(0, replicaManager.underReplicatedPartitionCount,
          "No partitions should be under-replicated when ISR == RF")
        assertEquals(0, replicaManager.atMinIsrPartitionCount,
          "No partitions should be at-min-ISR when ISR(3) > min.isr(2)")
        assertEquals(0, replicaManager.underMinIsrPartitionCount,
          "No partitions should be under-min-ISR when ISR(3) > min.isr(2)")

        // --- State 2: ISR shrinks to [1,2] ---
        // Under-replicated: yes (ISR=2 < RF=3)
        // At min ISR: yes (ISR=2 == min.isr=2)
        // Under min ISR: no (ISR=2 >= min.isr=2)
        val shrinkDelta1 = new TopicsDelta(initialImage.topics())
        shrinkDelta1.replay(new PartitionChangeRecord()
          .setTopicId(consolidatingTopicId).setPartitionId(0)
          .setIsr(java.util.List.of(1, 2)).setLeader(1))
        shrinkDelta1.replay(new PartitionChangeRecord()
          .setTopicId(classicTopicId).setPartitionId(0)
          .setIsr(java.util.List.of(1, 2)).setLeader(1))

        val image2 = imageFromTopics(shrinkDelta1.apply())
        replicaManager.applyDelta(shrinkDelta1, image2)

        assertEquals(1, replicaManager.underReplicatedPartitionCount,
          "Only classic partition should count as under-replicated; consolidating excluded")
        assertEquals(1, replicaManager.atMinIsrPartitionCount,
          "Only classic partition should count as at-min-ISR; consolidating excluded")
        assertEquals(0, replicaManager.underMinIsrPartitionCount,
          "No partitions under-min-ISR when ISR(2) == min.isr(2)")

        // --- State 3: ISR shrinks to [1] ---
        // Under-replicated: yes (ISR=1 < RF=3)
        // At min ISR: no (ISR=1 != min.isr=2)
        // Under min ISR: yes (ISR=1 < min.isr=2)
        val shrinkDelta2 = new TopicsDelta(image2.topics())
        shrinkDelta2.replay(new PartitionChangeRecord()
          .setTopicId(consolidatingTopicId).setPartitionId(0)
          .setIsr(java.util.List.of(1)).setLeader(1))
        shrinkDelta2.replay(new PartitionChangeRecord()
          .setTopicId(classicTopicId).setPartitionId(0)
          .setIsr(java.util.List.of(1)).setLeader(1))

        val image3 = imageFromTopics(shrinkDelta2.apply())
        replicaManager.applyDelta(shrinkDelta2, image3)

        assertEquals(1, replicaManager.underReplicatedPartitionCount,
          "Only classic partition should count as under-replicated; consolidating excluded")
        assertEquals(0, replicaManager.atMinIsrPartitionCount,
          "No partitions at-min-ISR when ISR(1) < min.isr(2)")
        assertEquals(1, replicaManager.underMinIsrPartitionCount,
          "Only classic partition should count as under-min-ISR; consolidating excluded")
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testConsolidatingSwitchSealsRegistersThenStartsConsolidationOnClassicPrefixFlagCommit(): Unit = {
    // Drives a consolidating classic-to-diskless switch on the *leader* across four deltas:
    //   delta 1: bring the partition online as the leader of a pending switch. Like the first delta
    //     after a restart, no Partition exists yet, and the partition must still seal+register.
    //   delta 2: pending switch (epoch bumped) on an already-consolidating topic must seal+register,
    //     NOT take the consolidating become-leader branch (which would skip the seal and strand the
    //     switch in CLASSIC_TO_DISKLESS_SWITCH_PENDING). No consolidation fetcher starts yet.
    //   delta 3: seal commit (no leader field, so leader epoch unchanged but partition epoch bumped)
    //     re-enters applyLocalLeadersDelta via localChanges.leaders. The classic prefix isn't in
    //     remote storage yet (phase 1), so no consolidation fetcher starts.
    //   delta 4: the classicPrefixInRemoteStorage commit takes the consolidating become-leader
    //     branch to start the fetcher from the local LEO (== seal).
    val topicName = disklessTopicPartition.topic()
    val topicId = disklessTopicPartition.topicId
    val tp = disklessTopicPartition.topicPartition()
    val brokerId = 1
    val otherReplica = 2
    val sealOffset = 10L

    val mockIdlm = mock(classOf[InitDisklessLogManager])
    val mockReplicaFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockReplicaFetcherManager.removeFetcherForPartitions(any()))
      .thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = spy(createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockReplicaFetcherManager),
        initDisklessLogManager = Some(mockIdlm)
      ))
      try {
        val mockCfm = consolidationCtor.constructed().get(0)

        // The classic prefix is already fully on local disk: LEO == HW == seal.
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = sealOffset, hw = sealOffset)

        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

        // --- delta 1: bring the partition online as a (still pending) leader on this broker ---
        val onlineDelta = new TopicsDelta(TopicsImage.EMPTY)
        onlineDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val onlineRecord = new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, otherReplica))
          .setIsr(util.Arrays.asList(brokerId, otherReplica))
          .setLeader(brokerId)
          .setLeaderEpoch(0)
          .setPartitionEpoch(0)
        onlineRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
        onlineDelta.replay(onlineRecord)
        val onlineImage = imageFromTopics(onlineDelta.apply())
        replicaManager.applyDelta(onlineDelta, onlineImage)
        assertTrue(replicaManager.getPartition(tp).isInstanceOf[HostedPartition.Online[Partition]],
          "Partition should be online after the first delta")
        verify(mockIdlm, times(1)).registerPartition(any(classOf[Partition]), ArgumentMatchers.eq(topicId))
        verify(mockCfm, never()).addFetcherForPartitions(any())

        // --- delta 2: pending switch with a leader-epoch bump -> seal + register ---
        clearInvocations(mockCfm)
        val pendingDelta = new TopicsDelta(onlineImage.topics())
        val pendingRecord = new PartitionChangeRecord()
          .setTopicId(topicId)
          .setPartitionId(0)
          .setLeader(brokerId) // forces a leader-epoch bump so it lands in localChanges.leaders
        pendingRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
        pendingDelta.replay(pendingRecord)
        val pendingImage = imageFromTopics(pendingDelta.apply())
        assertTrue(pendingDelta.localChanges(brokerId).leaders.containsKey(tp),
          "Epoch bump should put the pending switch in localChanges.leaders")
        replicaManager.applyDelta(pendingDelta, pendingImage)

        // Seal+register ran (not the consolidating become-leader branch), and no consolidation
        // fetcher was started for the partition while the seal is still pending.
        verify(mockIdlm, times(2)).registerPartition(any(classOf[Partition]), ArgumentMatchers.eq(topicId))
        val leaderEpochAfterSeal = replicaManager.getPartition(tp)
          .asInstanceOf[HostedPartition.Online[Partition]].partition.getLeaderEpoch
        verify(mockCfm, never()).addFetcherForPartitions(any())

        // --- delta 3: seal commit (PENDING -> committed seal), no leader-epoch bump ---
        clearInvocations(mockCfm)
        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp)).thenReturn(sealOffset)
        when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(true)
        val sealDelta = new TopicsDelta(pendingImage.topics())
        val sealRecord = new PartitionChangeRecord()
          .setTopicId(topicId)
          .setPartitionId(0)
        sealRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset))
        sealDelta.replay(sealRecord)
        // The seal commit leaves the leader epoch unchanged but bumps the partition epoch, so the
        // led partition still re-enters applyLocalLeadersDelta through localChanges.leaders.
        assertTrue(sealDelta.localChanges(brokerId).leaders.containsKey(tp),
          "Seal commit should re-enter applyLocalLeadersDelta via the partition-epoch bump")
        val sealImage = imageFromTopics(sealDelta.apply())
        replicaManager.applyDelta(sealDelta, sealImage)

        // The classic prefix isn't in remote storage yet, so no consolidation fetcher starts.
        verify(mockCfm, never()).addFetcherForPartitions(any())

        // --- delta 4: the controller records that the classic prefix is in remote storage ---
        when(replicaManager.inklessMetadataView().isClassicPrefixWaitingForUpload(tp)).thenReturn(false)
        when(replicaManager.inklessMetadataView().isClassicPrefixInRemoteStorage(tp)).thenReturn(true)
        val flagDelta = new TopicsDelta(sealImage.topics())
        // Like the controller, set the leader field so the flag commit bumps the leader epoch.
        val flagRecord = new PartitionChangeRecord()
          .setTopicId(topicId)
          .setPartitionId(0)
          .setLeader(brokerId)
        flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
        flagDelta.replay(flagRecord)
        assertTrue(flagDelta.localChanges(brokerId).leaders.containsKey(tp),
          "Flag commit should re-enter applyLocalLeadersDelta via the leader-epoch bump")
        replicaManager.applyDelta(flagDelta, imageFromTopics(flagDelta.apply()))

        // Consolidation now starts from the local LEO (== seal) via the consolidating become-leader
        // branch.
        verify(mockCfm).addFetcherForPartitions(
          Map(tp -> InitialFetchState(
            topicId = Some(topicId),
            leader = new BrokerEndPoint(-1, "diskless", -1),
            currentLeaderEpoch = leaderEpochAfterSeal + 1,
            initOffset = sealOffset
          ))
        )
      } finally {
        replicaManager.shutdown(checkpointHW = false)
        verify(consolidationCtor.constructed().get(0)).shutdown()
      }
    } finally {
      consolidationCtor.close()
    }
  }

  @Test
  def testRearmAfterLoweringMinIsrLetsAStuckPendingSwitchReachTheSeal(): Unit = {
    // A pending switch stalls when the ISR drops below min.insync.replicas after the leader sealed with
    // its high watermark below its log end offset: the high watermark can't advance, so the leader never
    // proposes the seal. Lowering min.insync.replicas alone doesn't recompute the high watermark, because
    // nothing appends or fetches while the switch is pending. The rearm record bumps the leader epoch,
    // and the makeLeader it triggers advances the high watermark to the log end offset.
    val topicName = disklessTopicPartition.topic()
    val topicId = disklessTopicPartition.topicId
    val tp = disklessTopicPartition.topicPartition()
    val brokerId = 1
    val lostReplica = 2
    val leo = 10L
    val staleHw = 5L

    val logProps = new Properties()
    logProps.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")

    val mockIdlm = mock(classOf[InitDisklessLogManager])
    val mockReplicaFetcherManager = mock(classOf[ReplicaFetcherManager])
    when(mockReplicaFetcherManager.removeFetcherForPartitions(any()))
      .thenReturn(Map.empty[TopicPartition, PartitionFetchState])

    val ctorInit: MockedConstruction.MockInitializer[ConsolidationFetcherManager] = {
      case (mock, _) =>
        when(mock.removeFetcherForPartitions(any())).thenReturn(Map.empty[TopicPartition, PartitionFetchState])
    }
    val consolidationCtor = mockConstruction(classOf[ConsolidationFetcherManager], ctorInit)
    try {
      val replicaManager = spy(createReplicaManager(
        List(topicName),
        disklessRemoteStorageConsolidationEnabled = true,
        consolidatingDisklessTopics = Set(topicName),
        mockReplicaFetcherManager = Some(mockReplicaFetcherManager),
        initDisklessLogManager = Some(mockIdlm),
        defaultLogConfig = Some(new LogConfig(logProps))
      ))
      try {
        val log = replicaManager.logManager.getOrCreateLog(tp, true, false, Optional.of(topicId))
        populateLocalLogAtLeoAndCheckpointedHwm(replicaManager, tp, log, leo = leo, hw = staleHw)

        when(replicaManager.inklessMetadataView().getClassicToDisklessStartOffset(tp))
          .thenReturn(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)

        // The other replica already left the ISR, so the ISR is below min.insync.replicas=2.
        val onlineDelta = new TopicsDelta(TopicsImage.EMPTY)
        onlineDelta.replay(new TopicRecord().setName(topicName).setTopicId(topicId))
        val onlineRecord = new PartitionRecord()
          .setPartitionId(0)
          .setTopicId(topicId)
          .setReplicas(util.Arrays.asList(brokerId, lostReplica))
          .setIsr(util.List.of(brokerId))
          .setLeader(brokerId)
          .setLeaderEpoch(0)
          .setPartitionEpoch(0)
        onlineRecord.unknownTaggedFields().add(
          InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
        onlineDelta.replay(onlineRecord)
        val onlineImage = imageFromTopics(onlineDelta.apply())
        replicaManager.applyDelta(onlineDelta, onlineImage)
        // The first delta already shows this broker as the pending leader, so it seals and registers.
        verify(mockIdlm, times(1)).registerPartition(any(classOf[Partition]), ArgumentMatchers.eq(topicId))

        def partition: Partition =
          replicaManager.getPartition(tp).asInstanceOf[HostedPartition.Online[Partition]].partition
        def rearmRecord(): PartitionChangeRecord = {
          // The record that AlterDisklessSwitch writes: same leader, pending seal.
          val record = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0).setLeader(brokerId)
          record.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(
              PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING))
          record
        }

        // The pending switch seals and registers again, but the high watermark stays below the log end offset.
        val pendingDelta = new TopicsDelta(onlineImage.topics())
        pendingDelta.replay(rearmRecord())
        val pendingImage = imageFromTopics(pendingDelta.apply())
        replicaManager.applyDelta(pendingDelta, pendingImage)
        verify(mockIdlm, times(2)).registerPartition(any(classOf[Partition]), ArgumentMatchers.eq(topicId))
        assertTrue(partition.isUnderMinIsr)
        assertEquals(staleHw, partition.localLogOrException.highWatermark)
        assertEquals(leo, partition.localLogOrException.logEndOffset)

        // Lowering min.insync.replicas updates the log config but doesn't move the high watermark.
        val lowerMinIsr = new Properties()
        lowerMinIsr.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
        replicaManager.logManager.updateTopicConfig(topicName, lowerMinIsr, false, false)
        assertFalse(partition.isUnderMinIsr)
        assertEquals(staleHw, partition.localLogOrException.highWatermark)

        // Rearm: the leader seals and registers again, and its high watermark reaches the sealed log end
        // offset, so the leader can propose the seal.
        val rearmDelta = new TopicsDelta(pendingImage.topics())
        rearmDelta.replay(rearmRecord())
        replicaManager.applyDelta(rearmDelta, imageFromTopics(rearmDelta.apply()))
        verify(mockIdlm, times(3)).registerPartition(any(classOf[Partition]), ArgumentMatchers.eq(topicId))
        assertEquals(leo, partition.localLogOrException.highWatermark)
        assertEquals(leo, partition.localLogOrException.logEndOffset)
      } finally {
        replicaManager.shutdown(checkpointHW = false)
      }
    } finally {
      consolidationCtor.close()
    }
  }
}
