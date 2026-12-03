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

import com.yammer.metrics.core.Meter
import io.aiven.inkless.common.SharedState
import io.aiven.inkless.common.metrics.PartitionRateTracker
import io.aiven.inkless.consume.{ConcatenatedRecords, FetchHandler, FetchOffsetHandler, Reader}
import io.aiven.inkless.storage_backend.common.ObjectFetcher
import io.aiven.inkless.control_plane.{AdvanceCrossTierLogStartOffsetRequest, AdvanceCrossTierLogStartOffsetResponse, AvailabilityGatedControlPlane, BatchInfo, ControlPlaneAvailability, ControlPlaneUnavailableException, FindBatchRequest, FindBatchResponse, InitDisklessLogProducerState, ListOffsetsRequest => CpListOffsetsRequest}
import io.aiven.inkless.delete.{ConsolidatedDisklessLogPrunerMetrics, DeleteRecordsInterceptor, FileCleaner, RetentionEnforcer, TopicPurger}
import io.aiven.inkless.produce.AppendHandler
import kafka.cluster.PartitionListener
import kafka.controller.StateChangeLogger
import io.aiven.inkless.consolidation.{ConsolidatedDisklessLogPruner, ConsolidationFetcherManager, ConsolidationMetrics, ConsolidationReconciler, DelayedConsolidationFetch}
import kafka.cluster.Partition
import kafka.log.LogManager
import kafka.server.DisklessFetchOffsetRouter.ClassicSearchRange
import kafka.server.HostedPartition.Online
import kafka.server.QuotaFactory.QuotaManagers
import kafka.server.ReplicaManager.{ConsolidationDeferredListOffsetsRateMetricName, AtMinIsrPartitionCountMetricName, ConsolidationFetchBytesInPerSecMetricName, ConsolidationHighWatermarkLagFetchRateMetricName, ConsolidationHighWatermarkLagPartitionCountMetricName, ConsolidationLocalBytesPerSecMetricName, ConsolidationSupplementBytesPerSecMetricName, ConsolidationSupplementRateMetricName, FailedIsrUpdatesPerSecMetricName, IsrExpandsPerSecMetricName, IsrShrinksPerSecMetricName, LeaderCountMetricName, OfflineReplicaCountMetricName, PartitionCountMetricName, PartitionsWithLateTransactionsCountMetricName, ProducerIdCountMetricName, ReassigningPartitionsMetricName, SealedPartitionsCountMetricName, DisklessSwitchedReplicasOutsideIsrCountMetricName, UnderMinIsrPartitionCountMetricName, UnderReplicatedPartitionsMetricName, DisklessSwitchedPrefixLagMetricName, DisklessSwitchedPrefixMissingFetchRateMetricName, ConsolidationDeferredPrefixFetchRateMetricName, PrefixDeferralLogGapMs, createLogReadResult, isListOffsetsTimestampUnsupported}
import kafka.server.metadata.{InklessMetadataView, KRaftMetadataCache}
import kafka.server.share.DelayedShareFetch
import kafka.utils._
import org.apache.kafka.common.{IsolationLevel, KafkaException, Node, TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.errors._
import org.apache.kafka.common.internals.{Plugin, Topic}
import org.apache.kafka.common.message.DeleteRecordsResponseData.DeleteRecordsPartitionResult
import org.apache.kafka.common.message.DescribeLogDirsResponseData.DescribeLogDirsTopic
import org.apache.kafka.common.message.ListOffsetsRequestData.{ListOffsetsPartition, ListOffsetsTopic}
import org.apache.kafka.common.message.ListOffsetsResponseData.{ListOffsetsPartitionResponse, ListOffsetsTopicResponse}
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.{OffsetForLeaderPartition, OffsetForLeaderTopic}
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.{EpochEndOffset, OffsetForLeaderTopicResult}
import org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse
import org.apache.kafka.common.message.{DescribeLogDirsResponseData, DescribeProducersResponseData, FetchResponseData}
import org.apache.kafka.common.metrics.Metrics
import org.apache.kafka.common.network.ListenerName
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record._
import org.apache.kafka.common.replica.PartitionView.DefaultPartitionView
import org.apache.kafka.common.replica.ReplicaView.DefaultReplicaView
import org.apache.kafka.common.replica._
import org.apache.kafka.common.requests.FetchRequest.PartitionData
import org.apache.kafka.common.requests.ProduceResponse.PartitionResponse
import org.apache.kafka.common.requests._
import org.apache.kafka.common.utils.{Exit, Time, Utils}
import org.apache.kafka.coordinator.transaction.{AddPartitionsToTxnConfig, TransactionLogConfig}
import org.apache.kafka.image.{LocalReplicaChanges, MetadataImage, TopicsDelta}
import org.apache.kafka.metadata.{LeaderAndIsr, MetadataCache, PartitionRegistration}
import org.apache.kafka.metadata.LeaderConstants.NO_LEADER
import org.apache.kafka.server.common.{DirectoryEventHandler, RequestLocal, StopPartition}
import org.apache.kafka.server.log.remote.TopicPartitionLog
import org.apache.kafka.server.config.ReplicationConfigs
import org.apache.kafka.server.log.remote.storage.{LeaderEpochNotAvailableException, RemoteLogManager}
import org.apache.kafka.server.metrics.KafkaMetricsGroup
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.purgatory.{DelayedDeleteRecords, DelayedOperationPurgatory, DelayedRemoteListOffsets, DeleteRecordsPartitionStatus, ListOffsetsPartitionStatus, TopicPartitionOperationKey}
import org.apache.kafka.server.share.fetch.{DelayedShareFetchKey, DelayedShareFetchPartitionKey}
import org.apache.kafka.server.storage.log.{FetchParams, FetchPartitionData}
import org.apache.kafka.server.transaction.AddPartitionsToTxnManager
import org.apache.kafka.server.transaction.AddPartitionsToTxnManager.TransactionSupportedOperation
import org.apache.kafka.server.util.timer.{SystemTimer, TimerTask}
import org.apache.kafka.server.util.{Scheduler, ShutdownableThread}
import org.apache.kafka.server.{ActionQueue, DelayedActionQueue, LogReadResult, common}
import org.apache.kafka.storage.internals.checkpoint.{LazyOffsetCheckpoints, OffsetCheckpointFile, OffsetCheckpoints}
import org.apache.kafka.storage.internals.log.{AppendOrigin, FetchDataInfo, LeaderHwChange, LogAppendInfo, LogConfig, LogDirFailureChannel, LogOffsetMetadata, LogReadInfo, OffsetResultHolder, RecordValidationException, RemoteLogReadResult, RemoteStorageFetchInfo, UnifiedLog, VerificationGuard}
import org.apache.kafka.storage.log.metrics.BrokerTopicStats
import org.slf4j.LoggerFactory

import java.io.{File, IOException}
import java.lang.{Long => JLong}
import java.nio.ByteBuffer
import java.nio.file.{Files, Paths}
import java.util
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, Future, RejectedExecutionException, TimeUnit}
import java.util.{Collections, Optional, OptionalInt, OptionalLong}
import java.util.function.Consumer
import java.util.stream.Collectors
import scala.collection.{Map, Seq, Set, immutable, mutable}
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters.RichOptional
import scala.util.control.NonFatal

/*
 * Result metadata of a log append operation on the log
 */
case class LogAppendResult(info: LogAppendInfo,
                           exception: Option[Throwable],
                           hasCustomErrorMessage: Boolean) {
  def error: Errors = exception match {
    case None => Errors.NONE
    case Some(e) => Errors.forException(e)
  }

  def errorMessage: String = {
    exception match {
      case Some(e) if hasCustomErrorMessage => e.getMessage
      case _ => null
    }
  }
}

case class LogDeleteRecordsResult(requestedOffset: Long, lowWatermark: Long, exception: Option[Throwable] = None) {
  def error: Errors = exception match {
    case None => Errors.NONE
    case Some(e) => Errors.forException(e)
  }
}

/**
 * Trait to represent the state of hosted partitions. We create a concrete (active) Partition
 * instance when the broker receives a LeaderAndIsr request from the controller or a metadata
 * log record from the Quorum controller indicating that the broker should be either a leader
 * or follower of a partition.
 */
sealed trait HostedPartition

object HostedPartition {
  /**
   * This broker does not have any state for this partition locally.
   */
  final object None extends HostedPartition

  /**
   * This broker hosts the partition and it is online.
   */
  final case class Online(partition: Partition) extends HostedPartition

  /**
   * This broker hosts the partition, but it is in an offline log directory.
   */
  final case class Offline(partition: Option[Partition]) extends HostedPartition
}

object ReplicaManager {
  private val log = LoggerFactory.getLogger(classOf[ReplicaManager])

  /**
   * Splits the partitions of a `DeleteRecords` request by the state of their classic-to-diskless switch.
   * Returns the `INVALID_REQUEST` results of the partitions whose switch is pending or in phase 1, and the
   * offsets of the other partitions.
   */
  private[server] def rejectDeleteRecordsDuringSwitch(
    offsetPerPartition: Map[TopicPartition, Long],
    inklessMetadataView: InklessMetadataView
  ): (Map[TopicPartition, DeleteRecordsPartitionResult], Map[TopicPartition, Long]) = {
    val (switching, accepted) = offsetPerPartition.partition { case (topicPartition, _) =>
      inklessMetadataView.isClassicPrefixOnlyOnLocalDisks(topicPartition.topic, topicPartition.partition)
    }
    val rejected = switching.map { case (topicPartition, _) =>
      topicPartition -> new DeleteRecordsPartitionResult()
        .setPartitionIndex(topicPartition.partition)
        .setLowWatermark(DeleteRecordsResponse.INVALID_LOW_WATERMARK)
        .setErrorCode(Errors.INVALID_REQUEST.code)
    }
    (rejected, accepted)
  }

  val HighWatermarkFilename = "replication-offset-checkpoint"

  // A faster retry doesn't help: the remote log manager refreshes a follower's view of remote storage
  // on a much slower interval.
  private[server] val DeferredClassicPrefixDeletionRetryMs = 1000L

  private val LeaderCountMetricName = "LeaderCount"
  private val PartitionCountMetricName = "PartitionCount"
  private val OfflineReplicaCountMetricName = "OfflineReplicaCount"
  private val UnderReplicatedPartitionsMetricName = "UnderReplicatedPartitions"
  private val UnderMinIsrPartitionCountMetricName = "UnderMinIsrPartitionCount"
  private val AtMinIsrPartitionCountMetricName = "AtMinIsrPartitionCount"
  private val ReassigningPartitionsMetricName = "ReassigningPartitions"
  private val SealedPartitionsCountMetricName = "SealedPartitionsCount"
  private[server] val DisklessSwitchedReplicasOutsideIsrCountMetricName =
    "DisklessSwitchedReplicasOutsideIsrCount"
  private val PartitionsWithLateTransactionsCountMetricName = "PartitionsWithLateTransactionsCount"
  private val ProducerIdCountMetricName = "ProducerIdCount"
  private val IsrExpandsPerSecMetricName = "IsrExpandsPerSec"
  private val IsrShrinksPerSecMetricName = "IsrShrinksPerSec"
  private val FailedIsrUpdatesPerSecMetricName = "FailedIsrUpdatesPerSec"
  private val ConsolidationFetchBytesInPerSecMetricName = "ConsolidationFetchBytesInPerSec"
  private val ConsolidationSupplementRateMetricName = "ConsolidationSupplementRate"
  private val ConsolidationSupplementBytesPerSecMetricName = "ConsolidationSupplementBytesPerSec"
  private val ConsolidationLocalBytesPerSecMetricName = "ConsolidationLocalBytesPerSec"
  private val ConsolidationHighWatermarkLagFetchRateMetricName = "ConsolidationHighWatermarkLagFetchRate"
  private val ConsolidationHighWatermarkLagPartitionCountMetricName =
    "ConsolidationHighWatermarkLagPartitionCount"
  private[server] val DisklessSwitchedPrefixLagMetricName = "DisklessSwitchedPrefixLag"
  private val DisklessSwitchedPrefixMissingFetchRateMetricName =
    "DisklessSwitchedPrefixMissingFetchRate"
  private val ConsolidationDeferredPrefixFetchRateMetricName = "ConsolidationDeferredPrefixFetchRate"
  private val ConsolidationDeferredListOffsetsRateMetricName = "ConsolidationDeferredListOffsetsRate"

  // Far above the consumer retry backoff, so a quiet period has no consumer waiting.
  private val PrefixDeferralLogGapMs = 60000L

  private[server] val GaugeMetricNames = Set(
    LeaderCountMetricName,
    PartitionCountMetricName,
    OfflineReplicaCountMetricName,
    UnderReplicatedPartitionsMetricName,
    UnderMinIsrPartitionCountMetricName,
    AtMinIsrPartitionCountMetricName,
    ReassigningPartitionsMetricName,
    SealedPartitionsCountMetricName,
    DisklessSwitchedReplicasOutsideIsrCountMetricName,
    ConsolidationHighWatermarkLagPartitionCountMetricName,
    DisklessSwitchedPrefixLagMetricName,
    PartitionsWithLateTransactionsCountMetricName,
    ProducerIdCountMetricName
  )

  private[server] val MeterMetricNames = Set(
    IsrExpandsPerSecMetricName,
    IsrShrinksPerSecMetricName,
    FailedIsrUpdatesPerSecMetricName,
    ConsolidationFetchBytesInPerSecMetricName,
    ConsolidationSupplementRateMetricName,
    ConsolidationSupplementBytesPerSecMetricName,
    ConsolidationLocalBytesPerSecMetricName,
    ConsolidationHighWatermarkLagFetchRateMetricName,
    ConsolidationDeferredPrefixFetchRateMetricName,
    ConsolidationDeferredListOffsetsRateMetricName,
    DisklessSwitchedPrefixMissingFetchRateMetricName
  )

  private[server] val MetricNames = GaugeMetricNames.union(MeterMetricNames)

  private val timestampMinSupportedVersion: immutable.Map[Long, Short] = immutable.Map[Long, Short](
    ListOffsetsRequest.EARLIEST_TIMESTAMP -> 1.toShort,
    ListOffsetsRequest.LATEST_TIMESTAMP -> 1.toShort,
    ListOffsetsRequest.MAX_TIMESTAMP -> 7.toShort,
    ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP -> 8.toShort,
    ListOffsetsRequest.LATEST_TIERED_TIMESTAMP -> 9.toShort
  )

  def createLogReadResult(highWatermark: Long,
                          leaderLogStartOffset: Long,
                          leaderLogEndOffset: Long,
                          e: Throwable): LogReadResult = {
    new LogReadResult(new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY),
      Optional.empty(),
      highWatermark,
      leaderLogStartOffset,
      leaderLogEndOffset,
      -1L,
      -1L,
      OptionalLong.empty(),
      Optional.of(e))
  }

  def createLogReadResult(e: Throwable): LogReadResult = {
    new LogReadResult(new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY),
      Optional.empty(),
      UnifiedLog.UNKNOWN_OFFSET,
      UnifiedLog.UNKNOWN_OFFSET,
      UnifiedLog.UNKNOWN_OFFSET,
      UnifiedLog.UNKNOWN_OFFSET,
      -1L,
      OptionalLong.empty(),
      Optional.of(e))
  }

  private[server] def isListOffsetsTimestampUnsupported(timestamp: JLong, version: Short): Boolean = {
    timestamp < 0 &&
      (!timestampMinSupportedVersion.contains(timestamp) || version < timestampMinSupportedVersion(timestamp))
  }

  /**
   * Runs a periodic diskless task only while the control plane is reported available.
   *
   * Every one of these tasks starts by calling the control plane, so while it is reported
   * unavailable the tick can only fail. Skipping is quieter than letting each job fail.
   */
  def runIfControlPlaneAvailable(availability: ControlPlaneAvailability, task: String)(body: => Unit): Unit = {
    if (availability.isAvailable) {
      try {
        body
      } catch {
        // The pre-check and the body's own call are not atomic, so a concurrent reconfiguration can
        // still flip the control plane unavailable in between, and a task discovers that partway
        // through its own body instead of at this pre-check. Each task lets that failure propagate
        // ({@code catch (ControlPlaneUnavailableException e) { throw e; }} ahead of its own error
        // handling) so this one place is where it's caught.
        case _: ControlPlaneUnavailableException =>
          log.warn("Stopped {} partway through: control plane is {}", task, availability.state())
      }
    } else {
      log.debug("Skipping {}: control plane is {}", task, availability.state())
    }
  }
}

class ReplicaManager(val config: KafkaConfig,
                     metrics: Metrics,
                     time: Time,
                     scheduler: Scheduler,
                     val logManager: LogManager,
                     val remoteLogManager: Option[RemoteLogManager] = None,
                     quotaManagers: QuotaManagers,
                     val metadataCache: MetadataCache,
                     logDirFailureChannel: LogDirFailureChannel,
                     val alterPartitionManager: AlterPartitionManager,
                     val brokerTopicStats: BrokerTopicStats = new BrokerTopicStats(),
                     val isShuttingDown: AtomicBoolean = new AtomicBoolean(false),
                     delayedProducePurgatoryParam: Option[DelayedOperationPurgatory[DelayedProduce]] = None,
                     delayedFetchPurgatoryParam: Option[DelayedOperationPurgatory[DelayedFetch]] = None,
                     delayedDeleteRecordsPurgatoryParam: Option[DelayedOperationPurgatory[DelayedDeleteRecords]] = None,
                     delayedRemoteFetchPurgatoryParam: Option[DelayedOperationPurgatory[DelayedRemoteFetch]] = None,
                     delayedRemoteListOffsetsPurgatoryParam: Option[DelayedOperationPurgatory[DelayedRemoteListOffsets]] = None,
                     delayedShareFetchPurgatoryParam: Option[DelayedOperationPurgatory[DelayedShareFetch]] = None,
                     threadNamePrefix: Option[String] = None,
                     val brokerEpochSupplier: () => Long = () => -1,
                     addPartitionsToTxnManager: Option[AddPartitionsToTxnManager] = None,
                     val directoryEventHandler: DirectoryEventHandler = DirectoryEventHandler.NOOP,
                     val defaultActionQueue: ActionQueue = new DelayedActionQueue,
                     inklessSharedState: Option[SharedState] = None,
                     inklessMetadataView: Option[InklessMetadataView] = None,
                     initDisklessLogManager: Option[InitDisklessLogManager] = None
                     ) extends Logging {
  private val metricsGroup = new KafkaMetricsGroup(this.getClass)
  private val addPartitionsToTxnConfig = new AddPartitionsToTxnConfig(config)
  private val shareFetchPurgatoryName = "ShareFetch"
  private val delayedShareFetchTimer = new SystemTimer(shareFetchPurgatoryName)

  val delayedProducePurgatory = delayedProducePurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedProduce](
      "Produce", config.brokerId,
      config.producerPurgatoryPurgeIntervalRequests))
  val delayedFetchPurgatory = delayedFetchPurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedFetch](
      "Fetch", config.brokerId,
      config.fetchPurgatoryPurgeIntervalRequests))
  val delayedDeleteRecordsPurgatory = delayedDeleteRecordsPurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedDeleteRecords](
      "DeleteRecords", config.brokerId,
      config.deleteRecordsPurgatoryPurgeIntervalRequests))
  val delayedRemoteFetchPurgatory = delayedRemoteFetchPurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedRemoteFetch](
      "RemoteFetch", config.brokerId))
  val delayedRemoteListOffsetsPurgatory = delayedRemoteListOffsetsPurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedRemoteListOffsets](
      "RemoteListOffsets", config.brokerId))
  val delayedShareFetchPurgatory = delayedShareFetchPurgatoryParam.getOrElse(
    new DelayedOperationPurgatory[DelayedShareFetch](
      shareFetchPurgatoryName, delayedShareFetchTimer, config.brokerId,
      config.shareGroupConfig.shareFetchPurgatoryPurgeIntervalRequests))
  // Hosts long-poll DelayedConsolidationFetch operations created by the consolidation fetcher (DisklessLeaderEndPoint).
  // Kept separate from delayedFetchPurgatory because the latter is strictly typed to DelayedFetch.
  // Operations perform one initial metadata probe, then complete via maxWaitMs timeout if parked;
  // wake-up sites are intentionally not mirrored here to keep control-plane pressure bounded.
  //
  // purgeInterval = 0 (matches delayedRemoteFetchPurgatory) so completed ops release their captured response
  // references immediately for GC.
  // Each completed operation pins a Map[TopicIdPartition, FetchPartitionData] holding fetched records, 
  // bounded per partition by diskless.consolidation.fetch.max.bytes 
  // and in aggregate by diskless.consolidation.fetch.response.max.bytes.
  // The aggregate bound overshoots by at most one coordinate per find_batches call: find_batches admits a first
  // coordinate unconditionally only until the request has returned something (upstream's request-level
  // minOneMessage), then holds every later partition to the budget.
  // Without aggressive purging, watch lists accumulate up to ~purgeInterval completed ops worth of records
  // and exhaust the heap.
  val delayedConsolidationFetchPurgatory =
    new DelayedOperationPurgatory[DelayedConsolidationFetch](
      "ConsolidationFetch", config.brokerId, 0)

  private val _inklessMetadataView: InklessMetadataView = inklessMetadataView.getOrElse(new InklessMetadataView(metadataCache.asInstanceOf[KRaftMetadataCache], () => config.extractLogConfigMap))
  private val inklessAppendHandler: Option[AppendHandler] = inklessSharedState.map(new AppendHandler(_))
  private val inklessFetchHandler: Option[FetchHandler] = inklessSharedState.map(new FetchHandler(_))
  private val inklessFetchOffsetHandler: Option[FetchOffsetHandler] = inklessSharedState.map(new FetchOffsetHandler(_))
  private val disklessFetchOffsetRouter = new DisklessFetchOffsetRouter(
    _inklessMetadataView,
    config.disklessManagedReplicasEnabled,
    config.disklessRemoteStorageConsolidationEnabled,
    config.brokerId,
    delayedRemoteListOffsetsPurgatory,
    () => consolidationDeferredListOffsetsRate.mark()
  )
  private val inklessDeleteRecordsInterceptor: Option[DeleteRecordsInterceptor] = inklessSharedState.map(new DeleteRecordsInterceptor(_))
  private val inklessRetentionEnforcer: Option[RetentionEnforcer] =
    inklessSharedState.map(state => new RetentionEnforcer(state, config.disklessRemoteStorageConsolidationEnabled))
  private val inklessFileCleaner: Option[FileCleaner] = inklessSharedState.map(new FileCleaner(_))
  private val inklessTopicPurger: Option[TopicPurger] = inklessSharedState.map(new TopicPurger(_))

  def inklessControlPlaneAvailability(): Option[ControlPlaneAvailability] =
    inklessSharedState.map(_.controlPlaneAvailability())

  def inklessControlPlane(): Option[AvailabilityGatedControlPlane] =
    inklessSharedState.map(_.controlPlane()).collect { case gate: AvailabilityGatedControlPlane => gate }

  // --- Diskless Partition Consolidation Fields ---
  private val inklessConsolidationPruneMetrics: Option[ConsolidatedDisklessLogPrunerMetrics] =
    if (config.disklessRemoteStorageConsolidationEnabled)
      inklessSharedState.map(_ => new ConsolidatedDisklessLogPrunerMetrics())
    else
      None
  private val inklessConsolidatedDisklessLogPruner: Option[ConsolidatedDisklessLogPruner] =
    if (config.disklessRemoteStorageConsolidationEnabled)
      for {
        st <- inklessSharedState
        pruneMetrics <- inklessConsolidationPruneMetrics
      } yield new ConsolidatedDisklessLogPruner(
        this,
        _inklessMetadataView,
        st.controlPlane,
        st.config().maxBatchesPerConsolidationCleanupRequest(),
        pruneMetrics
      )
    else
      None
  private val consolidationMetrics: Option[ConsolidationMetrics] =
    if (config.disklessRemoteStorageConsolidationEnabled && inklessFetchHandler.isDefined && inklessFetchOffsetHandler.isDefined)
      Some(new ConsolidationMetrics())
    else
      None
  private val consolidationFetchHandler: Option[FetchHandler] =
    if (config.disklessRemoteStorageConsolidationEnabled) {
      inklessSharedState.map { state =>
        val reader = new Reader(
          state.time(),
          state.objectKeyCreator(),
          state.keyAlignmentStrategy(),
          state.cache(),
          state.controlPlane(),
          state.fetchStorage(),
          state.brokerTopicStats(),
          config.disklessConsolidationFetchMetadataThreadPoolSize,
          config.disklessConsolidationFetchDataThreadPoolSize,
          // Cold path: use backgroundStorage to bypass cache for unconsolidated blob fetches.
          // Lagging pool size is 0: the consolidation Reader always takes the cold path, so the cold
          // path reuses the (otherwise idle) consolidation data pool rather than allocating a second one.
          // Tune concurrency via diskless.consolidation.fetch.data.thread.pool.size.
          Optional.of[ObjectFetcher](state.backgroundStorage()),
          // Reuse the consumer lagging threshold (default -1 = cache TTL) as a recency cutoff.
          // isConsolidationFetch forces the cold *path* regardless; this only selects range alignment:
          // data younger than the cutoff is fixed-block aligned so the cache peek can reuse a
          // consumer-cached block, older data is bounding-range aligned for a cheaper cold fetch.
          state.config().fetchLaggingConsumerThresholdMs(),
          config.disklessConsolidationFetchLaggingRequestRateLimit,
          0, // use the consolidation data pool instead
          // no hedged fetch for consolidation
          0L, 0L,
          config.disklessConsolidationFindBatchesMaxPerPartition,
          new KafkaMetricsGroup("io.aiven.inkless.consolidation", "ConsolidationFetchMetrics"),
          "inkless-consolidation-",
          true // is consolidating fetch
        )
        new FetchHandler(reader)
      }
    } else {
      None
    }
  private val consolidationQuotaManager: Option[ReplicationQuotaManager] =
    if (config.disklessRemoteStorageConsolidationEnabled) {
      Some(quotaManagers.disklessConsolidationFetch)
    } else {
      None
    }

  private val consolidationFetcherManager: Option[ConsolidationFetcherManager] =
    if (config.disklessRemoteStorageConsolidationEnabled) {
      // consolidationQuotaManager is unconditionally Some(...) under this same flag (unlike the
      // handlers, which depend on inklessSharedState), so it needs no emptiness check here.
      if (consolidationFetchHandler.isEmpty || inklessFetchOffsetHandler.isEmpty) {
        throw new KafkaException("Remote storage consolidation is enabled, however Inkless doesn't seem to have " +
          "configured fetch handler or fetch offset handler ready.")
      }
      consolidationFetchHandler.zip(inklessFetchOffsetHandler)
        .zip(consolidationQuotaManager)
        .map { case ((fetchHandler, fetchOffsetHandler), quotaMgr) =>
          new ConsolidationFetcherManager(
            config,
            this,
            quotaMgr,
            fetchHandler,
            fetchOffsetHandler,
            consolidationMetrics
          )
        }
    } else {
      None
    }
  // -----------------------------------------------

  /* epoch of the controller that last changed the leader */
  @volatile private[server] var controllerEpoch: Int = 0
  protected val localBrokerId = config.brokerId
  protected val allPartitions = new ConcurrentHashMap[TopicPartition, HostedPartition]
  private val replicaStateChangeLock = new Object
  val replicaFetcherManager = createReplicaFetcherManager(metrics, time, threadNamePrefix, quotaManagers.follower)
  private[server] val replicaAlterLogDirsManager = createReplicaAlterLogDirsManager(quotaManagers.alterLogDirs, brokerTopicStats)
  private val highWatermarkCheckPointThreadStarted = new AtomicBoolean(false)
  @volatile private[server] var highWatermarkCheckpoints: Map[String, OffsetCheckpointFile] = logManager.liveLogDirs.map(dir =>
    (dir.getAbsolutePath, new OffsetCheckpointFile(new File(dir, ReplicaManager.HighWatermarkFilename), logDirFailureChannel))).toMap

  @volatile private var isInControlledShutdown = false

  this.logIdent = s"[ReplicaManager broker=$localBrokerId] "
  protected val stateChangeLogger = new StateChangeLogger(localBrokerId, inControllerContext = false, None)

  private val consolidationReconciler: Option[ConsolidationReconciler] =
    if (config.disklessRemoteStorageConsolidationEnabled) {
      if (!consolidationFetcherManager.isDefined || !consolidationMetrics.isDefined) {
        throw new KafkaException("Remote storage consolidation is enabled, however Inkless doesn't seem to " +
          "have configured consolidation fetch manager or metrics ready.")
      }
      Some(new ConsolidationReconciler(this, stateChangeLogger, consolidationMetrics.get, _inklessMetadataView, initialFetchOffset, consolidationFetcherManager.get, consolidationQuotaManager.get))
    } else {
      None
    }

  // Partitions in phase 2 of the classic-to-diskless switch that keep part of the local classic prefix
  // because this broker's remote log metadata doesn't cover it yet.
  private val deferredClassicPrefixDeletions = ConcurrentHashMap.newKeySet[TopicPartition]()

  private var logDirFailureHandler: LogDirFailureHandler = _

  private class LogDirFailureHandler(name: String) extends ShutdownableThread(name) {
    override def doWork(): Unit = {
      val newOfflineLogDir = logDirFailureChannel.takeNextOfflineLogDir()
      handleLogDirFailure(newOfflineLogDir)
    }
  }

  // Visible for testing
  private[server] val replicaSelectorPlugin: Option[Plugin[ReplicaSelector]] = createReplicaSelector(metrics)

  metricsGroup.newGauge(LeaderCountMetricName, () => leaderPartitionsIterator.size)
  // Visible for testing
  private[kafka] val partitionCount = metricsGroup.newGauge(PartitionCountMetricName, () => allPartitions.size)
  metricsGroup.newGauge(OfflineReplicaCountMetricName, () => offlinePartitionCount)
  metricsGroup.newGauge(UnderReplicatedPartitionsMetricName, () => underReplicatedPartitionCount)
  metricsGroup.newGauge(UnderMinIsrPartitionCountMetricName, () => underMinIsrPartitionCount)
  metricsGroup.newGauge(AtMinIsrPartitionCountMetricName, () => atMinIsrPartitionCount)
  metricsGroup.newGauge(ReassigningPartitionsMetricName, () => reassigningPartitionsCount)
  metricsGroup.newGauge(SealedPartitionsCountMetricName, () => sealedPartitionsCount)
  metricsGroup.newGauge(DisklessSwitchedReplicasOutsideIsrCountMetricName,
    () => disklessSwitchedReplicasOutsideIsrCount)
  metricsGroup.newGauge(ConsolidationHighWatermarkLagPartitionCountMetricName,
    () => consolidationHighWatermarkLagPartitionCount)
  metricsGroup.newGauge(DisklessSwitchedPrefixLagMetricName, () => disklessSwitchedPrefixLag)
  private val consolidationDeferredPrefixFetchRate: Meter =
    metricsGroup.newMeter(ConsolidationDeferredPrefixFetchRateMetricName, "fetches", TimeUnit.SECONDS)
  private val consolidationDeferredListOffsetsRate: Meter =
    metricsGroup.newMeter(ConsolidationDeferredListOffsetsRateMetricName, "requests", TimeUnit.SECONDS)
  private val lastPrefixDeferralLogMs = new AtomicLong(0L)
  private val lastEpochLookupDeferralLogMs = new AtomicLong(0L)
  metricsGroup.newGauge(PartitionsWithLateTransactionsCountMetricName, () => lateTransactionsCount)
  metricsGroup.newGauge(ProducerIdCountMetricName, () => producerIdCount)

  private def reassigningPartitionsCount: Int = leaderPartitionsIterator.count(_.isReassigning)

  private def sealedPartitionsCount: Int = leaderPartitionsIterator.count(_.isSealed)

  /**
   * Counts consolidating partitions whose local high watermark sits below their local log end
   * offset, so a consumer read of that range goes to Inkless.
   * Unlike ConsolidationHighWatermarkLagFetchRate this does not depend on consumer traffic,
   * so a stalled replica stays visible after consumers have moved past its log end offset.
   */
  private[server] def consolidationHighWatermarkLagPartitionCount: Int = onlinePartitionsIterator.count { partition =>
    isManagedConsolidatingDisklessPartition(partition.topicPartition) &&
      partition.log.exists(log => log.highWatermark < log.logEndOffset)
  }

  /**
   * Records below the classic-to-diskless seal that this broker's replicas have not replicated.
   * Zero means every replica here holds its prefix; a value that stops falling is a replica that has
   * stopped catching up. A partition rebuilding from the remote tier and one whose prefix is gone look
   * the same: telling them apart needs the tier's coverage of [0, seal).
   */
  private[server] def disklessSwitchedPrefixLag: Long = onlinePartitionsIterator.map { partition =>
    val seal = _inklessMetadataView.getClassicToDisklessStartOffset(partition.topicPartition)
    if (seal < 0L) 0L else partition.log.map(log => Math.max(0L, seal - log.logEndOffset)).getOrElse(0L)
  }.sum

  private def lateTransactionsCount: Int = {
    val currentTimeMs = time.milliseconds()
    leaderPartitionsIterator.count(_.hasLateTransaction(currentTimeMs))
  }

  def producerIdCount: Int = onlinePartitionsIterator.map(_.producerIdCount).sum

  val isrExpandRate: Meter = metricsGroup.newMeter(IsrExpandsPerSecMetricName, "expands", TimeUnit.SECONDS)
  val isrShrinkRate: Meter = metricsGroup.newMeter(IsrShrinksPerSecMetricName, "shrinks", TimeUnit.SECONDS)
  val failedIsrUpdatesRate: Meter = metricsGroup.newMeter(FailedIsrUpdatesPerSecMetricName, "failedUpdates", TimeUnit.SECONDS)
  private val consolidationFetchBytesInPerSec: Meter = metricsGroup.newMeter(ConsolidationFetchBytesInPerSecMetricName, "bytes", TimeUnit.SECONDS)
  private val consolidationSupplementRate: Meter = metricsGroup.newMeter(ConsolidationSupplementRateMetricName, "supplements", TimeUnit.SECONDS)
  private val consolidationSupplementBytesPerSec: Meter = metricsGroup.newMeter(ConsolidationSupplementBytesPerSecMetricName, "bytes", TimeUnit.SECONDS)
  private val consolidationLocalBytesPerSec: Meter = metricsGroup.newMeter(ConsolidationLocalBytesPerSecMetricName, "bytes", TimeUnit.SECONDS)
  private val consolidationHighWatermarkLagFetchRate: Meter =
    metricsGroup.newMeter(ConsolidationHighWatermarkLagFetchRateMetricName, "fetches", TimeUnit.SECONDS)
  private val disklessSwitchedPrefixMissingFetchRate: Meter =
    metricsGroup.newMeter(DisklessSwitchedPrefixMissingFetchRateMetricName, "fetches", TimeUnit.SECONDS)
  // Visible for testing
  private[server] val partitionRateTracker = new PartitionRateTracker(time, () => hostedPartitionsForRates())
  partitionRateTracker.registerMetrics(metricsGroup)

  private def hostedPartitionsForRates(): PartitionRateTracker.Hosted = {
    def isDiskless(topic: String): Boolean =
      inklessSharedState.isDefined && _inklessMetadataView.isDisklessTopic(topic)

    val classicLeaders = leaderPartitionsIterator.count(partition => !Topic.isInternal(partition.topic) && !isDiskless(partition.topic))
    val disklessReplicas = if (inklessSharedState.isDefined) _inklessMetadataView.getDisklessReplicaCount(localBrokerId) else 0
    new PartitionRateTracker.Hosted(classicLeaders, disklessReplicas, topicPartition =>
      if (isDiskless(topicPartition.topic)) PartitionRateTracker.Placement.DISKLESS
      else onlinePartition(topicPartition) match {
        case Some(partition) if partition.isLeader => PartitionRateTracker.Placement.CLASSIC_LEADER
        case Some(_) => PartitionRateTracker.Placement.CLASSIC_FOLLOWER
        case None => PartitionRateTracker.Placement.NOT_HOSTED
      })
  }

  /**
   * Records the bytes that the broker committed for a client produce request.
   */
  def recordClientBytesIn(topicPartition: TopicPartition, bytes: Int): Unit = {
    if (!Topic.isInternal(topicPartition.topic))
      partitionRateTracker.record(PartitionRateTracker.Direction.IN, topicPartition, bytes)
  }

  /**
   * Records the bytes that the broker sends to a consumer in a fetch response.
   */
  def recordClientBytesOut(topicPartition: TopicPartition, bytes: Int): Unit = {
    if (!Topic.isInternal(topicPartition.topic))
      partitionRateTracker.record(PartitionRateTracker.Direction.OUT, topicPartition, bytes)
  }

  /**
   * Returns true when this broker consolidates the topic: the feature is enabled here and the topic
   * is diskless with remote storage. Says nothing about the classic-to-diskless switch phase, so a
   * topic whose switch is still `CLASSIC_TO_DISKLESS_SWITCH_PENDING` already reads as consolidating.
   */
  private def consolidationEnabledFor(topic: String): Boolean =
    config.disklessRemoteStorageConsolidationEnabled && _inklessMetadataView.isConsolidatingDisklessTopic(topic)

  /**
   * Returns true when this broker consolidates the partition. Unlike the topic-level check, it is false
   * in phase 1 of the classic-to-diskless switch: the seal is committed, but `classicPrefixInRemoteStorage`
   * is unset, so the classic prefix lives only on local disks and every local log stays at the seal. A
   * pending switch still reads as consolidating because the pending paths gate on the sentinel themselves.
   */
  private[server] def consolidationActiveFor(tp: TopicPartition): Boolean =
    consolidationEnabledFor(tp.topic) && !_inklessMetadataView.isClassicPrefixWaitingForUpload(tp)

  private[server] def disklessSwitchedReplicasOutsideIsrCount: Int = onlinePartitionsIterator.count { partition =>
    val topicPartition = partition.topicPartition
    val seal = _inklessMetadataView.getClassicToDisklessStartOffset(topicPartition)
    seal >= 0L &&
      partition.log.exists(_.logEndOffset >= seal) &&
      !_inklessMetadataView.isReplicaInIsr(topicPartition, config.brokerId)
  }

  def recordConsolidationFetchBytesIn(bytes: Long): Unit = consolidationFetchBytesInPerSec.mark(bytes)

  def underReplicatedPartitionCount: Int = leaderPartitionsIterator.count { partition =>
    partition.isUnderReplicated && !consolidationActiveFor(partition.topicPartition)
  }

  def underMinIsrPartitionCount: Int = leaderPartitionsIterator.count { partition =>
    partition.isUnderMinIsr && !consolidationActiveFor(partition.topicPartition)
  }

  def atMinIsrPartitionCount: Int = leaderPartitionsIterator.count { partition =>
    partition.isAtMinIsr && !consolidationActiveFor(partition.topicPartition)
  }

  def startHighWatermarkCheckPointThread(): Unit = {
    if (highWatermarkCheckPointThreadStarted.compareAndSet(false, true))
      scheduler.schedule("highwatermark-checkpoint", () => checkpointHighWatermarks(), 0L, config.replicaHighWatermarkCheckpointIntervalMs)
  }

  // When ReplicaAlterDirThread finishes replacing a current replica with a future replica, it will
  // remove the partition from the partition state map. But it will not close itself even if the
  // partition state map is empty. Thus we need to call shutdownIdleReplicaAlterDirThread() periodically
  // to shutdown idle ReplicaAlterDirThread
  private def shutdownIdleReplicaAlterLogDirsThread(): Unit = {
    replicaAlterLogDirsManager.shutdownIdleFetcherThreads()
  }

  def resizeFetcherThreadPool(newSize: Int): Unit = {
    replicaFetcherManager.resizeThreadPool(newSize)
  }

  def getLog(topicPartition: TopicPartition): Option[UnifiedLog] = logManager.getLog(topicPartition)

  def startup(): Unit = {
    // start ISR expiration thread
    // A follower can lag behind leader for up to config.replicaLagTimeMaxMs x 1.5 before it is removed from ISR
    scheduler.schedule("isr-expiration", () => maybeShrinkIsr(), 0L, config.replicaLagTimeMaxMs / 2)
    scheduler.schedule("shutdown-idle-replica-alter-log-dirs-thread", () => shutdownIdleReplicaAlterLogDirsThread(), 0L, 10000L)

    logDirFailureHandler = new LogDirFailureHandler("LogDirFailureHandler")
    logDirFailureHandler.start()
    addPartitionsToTxnManager.foreach(_.start())
    remoteLogManager.foreach(rlm => rlm.setDelayedOperationPurgatory(delayedRemoteListOffsetsPurgatory))

    val partitionRateWindowMs = config.inklessConfig.partitionRateWindow().toMillis
    scheduler.schedule("inkless-partition-rate-snapshot", () => partitionRateTracker.snapshot(),
      partitionRateWindowMs, partitionRateWindowMs)

    // Inkless threads
    inklessSharedState.map { sharedState =>
      val availability = sharedState.controlPlaneAvailability()

      scheduler.schedule("inkless-deferred-classic-prefix-deletion",
        () => retryDeferredClassicPrefixDeletions(),
        ReplicaManager.DeferredClassicPrefixDeletionRetryMs, ReplicaManager.DeferredClassicPrefixDeletionRetryMs)

      scheduler.schedule("inkless-retention-enforcer",
        () => ReplicaManager.runIfControlPlaneAvailable(availability, "inkless-retention-enforcer") {
          inklessRetentionEnforcer.foreach(_.run())
        }, config.logInitialTaskDelayMs, 500L)  // the real interval is inside

      scheduler.schedule("inkless-file-cleaner",
        () => ReplicaManager.runIfControlPlaneAvailable(availability, "inkless-file-cleaner") {
          inklessFileCleaner.foreach(_.run())
        }, sharedState.config().fileCleanerInterval().toMillis, sharedState.config().fileCleanerInterval().toMillis)

      scheduler.schedule("inkless-topic-purger",
        () => ReplicaManager.runIfControlPlaneAvailable(availability, "inkless-topic-purger") {
          inklessTopicPurger.foreach(_.run())
        }, sharedState.config().topicPurgerInterval().toMillis, sharedState.config().topicPurgerInterval().toMillis)

      // The default 30s task delay would leave EARLIEST wrong for up to 30s after every startup.
      scheduler.schedule("inkless-cross-tier-log-start-reporter",
        () => ReplicaManager.runIfControlPlaneAvailable(availability, "inkless-cross-tier-log-start-reporter") {
          sharedState.crossTierLogStartReporter().run()
        }, sharedState.config().crossTierLogStartReportInterval().toMillis,
        sharedState.config().crossTierLogStartReportInterval().toMillis)

      inklessConsolidatedDisklessLogPruner.foreach { pruner =>
        scheduler.schedule("inkless-consolidated-diskless-log-pruner",
          () => ReplicaManager.runIfControlPlaneAvailable(availability, "inkless-consolidated-diskless-log-pruner") {
            pruner.run()
          }, sharedState.config.consolidationCleanupInterval.toMillis,
          sharedState.config.consolidationCleanupInterval.toMillis)
      }
    }
  }

  private def maybeRemoveTopicMetrics(topic: String): Unit = {
    val topicHasNonOfflinePartition = allPartitions.values.asScala.exists {
      case online: HostedPartition.Online => topic == online.partition.topic
      case HostedPartition.None | HostedPartition.Offline(_) => false
    }
    if (!topicHasNonOfflinePartition) // nothing online or deferred
      brokerTopicStats.removeMetrics(topic)
  }

  private def completeDelayedOperationsWhenNotPartitionLeader(topicPartition: TopicPartition, topicId: Option[Uuid]): Unit = {
    val topicPartitionOperationKey = new TopicPartitionOperationKey(topicPartition)
    delayedProducePurgatory.checkAndComplete(topicPartitionOperationKey)
    delayedFetchPurgatory.checkAndComplete(topicPartitionOperationKey)
    delayedRemoteFetchPurgatory.checkAndComplete(topicPartitionOperationKey)
    delayedRemoteListOffsetsPurgatory.checkAndComplete(topicPartitionOperationKey)
    if (topicId.isDefined) delayedShareFetchPurgatory.checkAndComplete(
      new DelayedShareFetchPartitionKey(topicId.get, topicPartition.partition()))
  }

  /**
   * Complete any local follower fetches that have been unblocked since new data is available
   * from the leader for one or more partitions. Should only be called by ReplicaFetcherThread
   * after successfully replicating from the leader.
   */
  private[server] def completeDelayedFetchRequests(topicPartitions: Seq[TopicPartition]): Unit = {
    topicPartitions.foreach(tp => delayedFetchPurgatory.checkAndComplete(new TopicPartitionOperationKey(tp)))
  }

  /**
   * Complete any delayed share fetch requests that have been unblocked since new data is available from the leader
   * for one of the partitions. This could happen due to acknowledgements, acquisition lock timeout of records, partition
   * locks getting freed and release of acquired records due to share session close.
   * @param delayedShareFetchKey The key corresponding to which the share fetch request has been stored in the purgatory
   */
  private[server] def completeDelayedShareFetchRequest(delayedShareFetchKey: DelayedShareFetchKey): Unit = {
    delayedShareFetchPurgatory.checkAndComplete(delayedShareFetchKey)
  }

  /**
   * Add and watch a share fetch request in the delayed share fetch purgatory corresponding to a set of keys in case it cannot be
   * completed instantaneously, otherwise complete it.
   * @param delayedShareFetch Refers to the DelayedOperation over share fetch request
   * @param delayedShareFetchKeys The keys corresponding to which the delayed share fetch request will be stored in the purgatory
   */
  private[server] def addDelayedShareFetchRequest(delayedShareFetch: DelayedShareFetch,
                                                  delayedShareFetchKeys : util.List[DelayedShareFetchKey]): Unit = {
    delayedShareFetchPurgatory.tryCompleteElseWatch(delayedShareFetch, delayedShareFetchKeys)
  }

  /**
   * Add a timer task to the delayedShareFetchTimer.
   * @param timerTask The timer task to be added to the delayedShareFetchTimer
   */
  private[server] def addShareFetchTimerRequest(timerTask: TimerTask): Unit = {
    delayedShareFetchTimer.add(timerTask)
  }

  /**
   * Registers the provided listener to the partition iff the partition is online.
   */
  def maybeAddListener(partition: TopicPartition, listener: PartitionListener): Boolean = {
    getPartition(partition) match {
      case HostedPartition.Online(partition) =>
        partition.maybeAddListener(listener)
      case _ =>
        false
    }
  }

  /**
   * Removes the provided listener from the partition.
   */
  def removeListener(partition: TopicPartition, listener: PartitionListener): Unit = {
    getPartition(partition) match {
      case HostedPartition.Online(partition) =>
        partition.removeListener(listener)
      case _ => // Ignore
    }
  }

  /**
   * Stop the given partitions.
   *
   * @param partitionsToStop set of topic-partitions to be stopped which also indicates whether to remove the
   *                         partition data from the local and remote log storage.
   * @param keepRemoteLogMetadata true if the remote log manager only cancels the partition tasks and keeps the remote
   *                         log metadata subscription, because the broker recreates the replica in the same delta.
   *                         The remote log manager cancels the tasks even if the log deletion fails, because a copy
   *                         task that keeps running also keeps the copy progress of the deleted log.
   *
   * @return                 A map from partitions to exceptions which occurred.
   *                         If no errors occurred, the map will be empty.
   */
  private def stopPartitions(partitionsToStop: Set[StopPartition],
                             keepRemoteLogMetadata: Boolean = false): Map[TopicPartition, Throwable] = {
    // First stop fetchers for all partitions.
    val partitions = partitionsToStop.map(_.topicPartition)
    replicaFetcherManager.removeFetcherForPartitions(partitions)
    replicaAlterLogDirsManager.removeFetcherForPartitions(partitions)
    consolidationFetcherManager.foreach(_.removeFetcherForPartitions(partitions))
    consolidationMetrics.foreach { metrics =>
      partitions.foreach(tp => metrics.unregisterPartition(tp))
    }

    // Second remove deleted partitions from the partition map. Fetchers rely on the
    // ReplicaManager to get Partition's information so they must be stopped first.
    val partitionsToDelete = mutable.Set.empty[TopicPartition]
    partitionsToStop.foreach { stopPartition =>
      val topicPartition = stopPartition.topicPartition
      var topicId: Option[Uuid] = None
      if (stopPartition.deleteLocalLog) {
        getPartition(topicPartition) match {
          case hostedPartition: HostedPartition.Online =>
            if (allPartitions.remove(topicPartition, hostedPartition)) {
              maybeRemoveTopicMetrics(topicPartition.topic)
              // Logs are not deleted here. They are deleted in a single batch later on.
              // This is done to avoid having to checkpoint for every deletions.
              hostedPartition.partition.delete()
              topicId = hostedPartition.partition.topicId
            }

          case _ =>
        }
        partitionsToDelete += topicPartition
      }
      // If we were the leader, we may have some operations still waiting for completion.
      // We force completion to prevent them from timing out.
      completeDelayedOperationsWhenNotPartitionLeader(topicPartition, topicId)
    }

    // Third delete the logs and checkpoint.
    val errorMap = new mutable.HashMap[TopicPartition, Throwable]()
    val remotePartitionsToStop = partitionsToStop.filter {
      sp => logManager.getLog(sp.topicPartition).exists(unifiedLog => unifiedLog.remoteLogEnabled())
    }
    if (partitionsToDelete.nonEmpty) {
      // Delete the logs and checkpoint.
      logManager.asyncDelete(partitionsToDelete, isStray = false, (tp, e) => errorMap.put(tp, e))
    }
    remoteLogManager.foreach { rlm =>
      // exclude the partitions with offline/error state, unless the remote log manager only cancels their tasks
      val partitions = remotePartitionsToStop.filter(sp => keepRemoteLogMetadata || !errorMap.contains(sp.topicPartition))
        .map(sp => if (keepRemoteLogMetadata) new StopPartition(sp.topicPartition, false, false, false) else sp)
        .toSet.asJava
      if (!partitions.isEmpty) {
        rlm.stopPartitions(partitions, (tp, e) => errorMap.put(tp, e))
      }
    }
    errorMap
  }

  def topicIdPartition(topicPartition: TopicPartition): TopicIdPartition = {
    val topicId = metadataCache.getTopicId(topicPartition.topic())
    new TopicIdPartition(topicId, topicPartition)
  }

  def getPartition(topicPartition: TopicPartition): HostedPartition = {
    Option(allPartitions.get(topicPartition)).getOrElse(HostedPartition.None)
  }

  def isAddingReplica(topicPartition: TopicPartition, replicaId: Int): Boolean = {
    getPartition(topicPartition) match {
      case Online(partition) => partition.isAddingReplica(replicaId)
      case _ => false
    }
  }

  // Visible for testing
  def createPartition(topicPartition: TopicPartition): Partition = {
    val partition = Partition(topicPartition, time, this)
    addOnlinePartition(topicPartition, partition)
    partition
  }

  // Visible for testing
  private[server] def addOnlinePartition(topicPartition: TopicPartition, partition: Partition): Unit = {
    allPartitions.put(topicPartition, HostedPartition.Online(partition))
  }

  def onlinePartition(topicPartition: TopicPartition): Option[Partition] = {
    getPartition(topicPartition) match {
      case HostedPartition.Online(partition) => Some(partition)
      case _ => None
    }
  }

  // An iterator over all non offline partitions. This is a weakly consistent iterator; a partition made offline after
  // the iterator has been constructed could still be returned by this iterator.
  private def onlinePartitionsIterator: Iterator[Partition] = {
    allPartitions.values.asScala.iterator.flatMap {
      case HostedPartition.Online(partition) => Some(partition)
      case _ => None
    }
  }

  private def offlinePartitionCount: Int = {
    allPartitions.values.asScala.iterator.count(_.getClass == HostedPartition.Offline.getClass)
  }

  def getPartitionOrException(topicPartition: TopicPartition): Partition = {
    getPartitionOrError(topicPartition) match {
      case Left(Errors.KAFKA_STORAGE_ERROR) =>
        throw new KafkaStorageException(s"Partition $topicPartition is in an offline log directory")

      case Left(error) =>
        throw error.exception(s"Error while fetching partition state for $topicPartition")

      case Right(partition) => partition
    }
  }

  def getPartitionOrException(topicIdPartition: TopicIdPartition): Partition = {
    getPartitionOrError(topicIdPartition.topicPartition()) match {
      case Left(Errors.KAFKA_STORAGE_ERROR) =>
        throw new KafkaStorageException(s"Partition ${topicIdPartition.topicPartition()} is in an offline log directory")

      case Left(error) =>
        throw error.exception(s"Error while fetching partition state for ${topicIdPartition.topicPartition()}")

      case Right(partition) =>
        // Get topic id for an existing partition from disk if topicId is none get it from the metadata cache
        val topicId = partition.topicId.getOrElse(metadataCache.getTopicId(topicIdPartition.topic()))
        // If topic id is set to zero_uuid fall back to non topic id aware behaviour
        val topicIdNotProvided = topicIdPartition.topicId() == Uuid.ZERO_UUID
        if (topicIdNotProvided || topicId == topicIdPartition.topicId()) {
          partition
        } else {
          throw new UnknownTopicIdException(s"Partition $topicIdPartition's topic id doesn't match the one on disk $topicId.'")
        }
    }
  }

  def getPartitionOrError(topicPartition: TopicPartition): Either[Errors, Partition] = {
    getPartition(topicPartition) match {
      case HostedPartition.Online(partition) =>
        Right(partition)

      case HostedPartition.Offline(_) =>
        Left(Errors.KAFKA_STORAGE_ERROR)

      case HostedPartition.None if metadataCache.contains(topicPartition) =>
        // The topic exists, but this broker is no longer a replica of it, so we return NOT_LEADER_OR_FOLLOWER which
        // forces clients to refresh metadata to find the new location. This can happen, for example,
        // during a partition reassignment if a produce request from the client is sent to a broker after
        // the local replica has been deleted.
        Left(Errors.NOT_LEADER_OR_FOLLOWER)

      case HostedPartition.None =>
        Left(Errors.UNKNOWN_TOPIC_OR_PARTITION)
    }
  }

  def localLogOrException(topicPartition: TopicPartition): UnifiedLog = {
    getPartitionOrException(topicPartition).localLogOrException
  }

  def futureLocalLogOrException(topicPartition: TopicPartition): UnifiedLog = {
    getPartitionOrException(topicPartition).futureLocalLogOrException
  }

  def futureLogExists(topicPartition: TopicPartition): Boolean = {
    getPartitionOrException(topicPartition).futureLog.isDefined
  }

  def futureLogOrException(topicPartition: TopicPartition): UnifiedLog = {
    getPartitionOrException(topicPartition).futureLocalLogOrException
  }

  def localLog(topicPartition: TopicPartition): Option[UnifiedLog] = {
    onlinePartition(topicPartition).flatMap(_.log)
  }

  def tryCompleteActions(): Unit = defaultActionQueue.tryCompleteActions()

  def addToActionQueue(action: Runnable): Unit = defaultActionQueue.add(action)

  /**
   * Append messages to leader replicas of the partition, without waiting on replication.
   *
   * Noted that all pending delayed check operations are stored in a queue. All callers to ReplicaManager.appendRecordsToLeader()
   * are expected to call ActionQueue.tryCompleteActions for all affected partitions, without holding any conflicting
   * locks.
   *
   * @param requiredAcks                  the required acks -- it is only used to ensure that the append meets the
   *                                      required acks.
   * @param internalTopicsAllowed         boolean indicating whether internal topics can be appended to
   * @param origin                        source of the append request (ie, client, replication, coordinator)
   * @param entriesPerPartition           the records per topic partition to be appended.
   *                                      If topic partition contains Uuid.ZERO_UUID as topicId the method
   *                                      will fall back to the old behaviour and rely on topic name.
   * @param requestLocal                  container for the stateful instances scoped to this request -- this must correspond to the
   *                                      thread calling this method
   * @param actionQueue                   the action queue to use. ReplicaManager#defaultActionQueue is used by default.
   * @param verificationGuards            the mapping from topic partition to verification guards if transaction verification is used
   */
  def appendRecordsToLeader(
    requiredAcks: Short,
    internalTopicsAllowed: Boolean,
    origin: AppendOrigin,
    entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
    requestLocal: RequestLocal = RequestLocal.noCaching,
    actionQueue: ActionQueue = this.defaultActionQueue,
    verificationGuards: Map[TopicPartition, VerificationGuard] = Map.empty
  ): Map[TopicIdPartition, LogAppendResult] = {
    val startTimeMs = time.milliseconds
    val localProduceResultsWithTopicId = appendToLocalLog(
      internalTopicsAllowed = internalTopicsAllowed,
      origin,
      entriesPerPartition,
      requiredAcks,
      requestLocal,
      verificationGuards.toMap
    )
    debug("Produce to local log in %d ms".format(time.milliseconds - startTimeMs))

    addCompletePurgatoryAction(actionQueue, localProduceResultsWithTopicId)

    localProduceResultsWithTopicId
  }

  /**
   * Append messages to leader replicas of the partition, and wait for them to be replicated to other replicas;
   * the callback function will be triggered either when timeout or the required acks are satisfied;
   * if the callback function itself is already synchronized on some object then pass this object to avoid deadlock.
   *
   * Noted that all pending delayed check operations are stored in a queue. All callers to ReplicaManager.appendRecords()
   * are expected to call ActionQueue.tryCompleteActions for all affected partitions, without holding any conflicting
   * locks.
   *
   * @param timeout                       maximum time we will wait to append before returning
   * @param requiredAcks                  number of replicas who must acknowledge the append before sending the response
   * @param internalTopicsAllowed         boolean indicating whether internal topics can be appended to
   * @param origin                        source of the append request (ie, client, replication, coordinator)
   * @param entriesPerPartition           the records per topic partition to be appended.
   *                                      If topic partition contains Uuid.ZERO_UUID as topicId the method
   *                                      will fall back to the old behaviour and rely on topic name.
   * @param responseCallback              callback for sending the response
   * @param recordValidationStatsCallback callback for updating stats on record conversions
   * @param requestLocal                  container for the stateful instances scoped to this request -- this must correspond to the
   *                                      thread calling this method
   * @param verificationGuards            the mapping from topic partition to verification guards if transaction verification is used
   */
  def appendRecords(timeout: Long,
                    requiredAcks: Short,
                    internalTopicsAllowed: Boolean,
                    origin: AppendOrigin,
                    entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
                    responseCallback: Map[TopicIdPartition, PartitionResponse] => Unit,
                    recordValidationStatsCallback: Map[TopicIdPartition, RecordValidationStats] => Unit = _ => (),
                    requestLocal: RequestLocal = RequestLocal.noCaching,
                    verificationGuards: Map[TopicPartition, VerificationGuard] = Map.empty): Unit = {
    if (!isValidRequiredAcks(requiredAcks)) {
      sendInvalidRequiredAcksResponse(entriesPerPartition, responseCallback)
      return
    }

    val (disklessEntries, classicEntries) = entriesPerPartition.partition { case (k, _) => _inklessMetadataView.isDisklessTopic(k.topic()) }

    val (pendingSwitchToDisklessEntries, readyDisklessEntries) = disklessEntries.partition { case (topicIdPartition, _) =>
      _inklessMetadataView.getClassicToDisklessStartOffset(topicIdPartition.topicPartition()) ==
        PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING
    }
    val pendingDisklessSwitchResult = pendingSwitchToDisklessEntries.map { case (tp, _) =>
      tp -> new PartitionResponse(Errors.REPLICA_NOT_AVAILABLE)
    }

    val disklessResponsesFuture = inklessAppendHandler match {
      case Some(interceptor) => interceptor.handle(readyDisklessEntries.asJava, requestLocal)
      case _ =>
        if (disklessEntries.nonEmpty)
          error(s"Received diskless entries to append for topics ${disklessEntries.keys.map(_.topic()).mkString(", ")} but diskless storage system is not enabled. " +
            "Returning empty response.")
        CompletableFuture.completedFuture(util.Map.of[TopicIdPartition, PartitionResponse]())
    }

    def classicResponseCallback(classicResult: Map[TopicIdPartition, PartitionResponse]): Unit = {
      disklessResponsesFuture.whenComplete { case (result, e) =>
        val disklessResult: Map[TopicIdPartition, PartitionResponse] = if (result != null) result.asScala else {
          error("Diskless append future failed", e)
          readyDisklessEntries.map{ case (tp, _) => tp -> new PartitionResponse(Errors.UNKNOWN_SERVER_ERROR)}
        }
        // Diskless append results do not complete purgatory actions to avoid overloading the control-plane.
        // only classic append results complete purgatory actions.
        responseCallback(disklessResult ++ pendingDisklessSwitchResult ++ classicResult)
      }
    }

    if (classicEntries.isEmpty) {
      classicResponseCallback(Map.empty)
      return
    }

    val sTime = time.milliseconds
    val localProduceResults = appendRecordsToLeader(
      requiredAcks,
      internalTopicsAllowed,
      origin,
      classicEntries,
      requestLocal,
      defaultActionQueue,
      verificationGuards
    )
    debug("Produce to local log in %d ms".format(time.milliseconds - sTime))

    val produceStatus = buildProducePartitionStatus(localProduceResults)

    recordValidationStatsCallback(localProduceResults.map { case (k, v) =>
      k -> v.info.recordValidationStats
    })

    maybeAddDelayedProduce(
      requiredAcks,
      timeout,
      classicEntries,
      localProduceResults,
      produceStatus,
      classicResponseCallback,
    )
  }

  /**
   * Handles the produce request by starting any transactional verification before appending.
   *
   * @param timeout                       maximum time we will wait to append before returning
   * @param requiredAcks                  number of replicas who must acknowledge the append before sending the response
   * @param internalTopicsAllowed         boolean indicating whether internal topics can be appended to
   * @param transactionalId               the transactional ID for the produce request or null if there is none.
   * @param entriesPerPartition           the records per partition to be appended
   * @param responseCallback              callback for sending the response
   * @param recordValidationStatsCallback callback for updating stats on record conversions
   * @param requestLocal                  container for the stateful instances scoped to this request -- this must correspond to the
   *                                      thread calling this method
   * @param transactionSupportedOperation determines the supported Operation based on the client's Request api version
   *
   * The responseCallback is wrapped so that it is scheduled on a request handler thread. There, it should be called with
   * that request handler thread's thread local and not the one supplied to this method.
   */
  def handleProduceAppend(timeout: Long,
                          requiredAcks: Short,
                          internalTopicsAllowed: Boolean,
                          transactionalId: String,
                          entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
                          responseCallback: Map[TopicIdPartition, PartitionResponse] => Unit,
                          recordValidationStatsCallback: Map[TopicIdPartition, RecordValidationStats] => Unit = _ => (),
                          requestLocal: RequestLocal = RequestLocal.noCaching,
                          transactionSupportedOperation: TransactionSupportedOperation): Unit = {

    val transactionalProducerInfo = mutable.HashSet[(Long, Short)]()
    val topicPartitionBatchInfo = mutable.Map[TopicPartition, Int]()
    val topicIds = entriesPerPartition.keys.map(tp => tp.topic() -> tp.topicId()).toMap
    entriesPerPartition.foreachEntry { (topicIdPartition, records) =>
      // Produce requests (only requests that require verification) should only have one batch per partition in "batches" but check all just to be safe.
      val transactionalBatches = records.batches.asScala.filter(batch => batch.hasProducerId && batch.isTransactional)
      transactionalBatches.foreach(batch => transactionalProducerInfo.add(batch.producerId, batch.producerEpoch))
      if (transactionalBatches.nonEmpty) topicPartitionBatchInfo.put(topicIdPartition.topicPartition(), records.firstBatch.baseSequence)
    }
    if (transactionalProducerInfo.size > 1) {
      throw new InvalidPidMappingException("Transactional records contained more than one producer ID")
    }

    def postVerificationCallback(newRequestLocal: RequestLocal,
                                 results: (Map[TopicPartition, Errors], Map[TopicPartition, VerificationGuard])): Unit = {
      val (preAppendErrors, verificationGuards) = results
      val errorResults: Map[TopicIdPartition, LogAppendResult] = preAppendErrors.map {
        case (topicPartition, error) =>
          // translate transaction coordinator errors to known producer response errors
          val customException =
            error match {
              case Errors.INVALID_TXN_STATE => Some(error.exception("Partition was not added to the transaction"))
              // Transaction verification can fail with a retriable error that older clients may not
              // retry correctly. Translate these to an error which will cause such clients to retry
              // the produce request. We pick `NOT_ENOUGH_REPLICAS` because it does not trigger a
              // metadata refresh.
              case Errors.NETWORK_EXCEPTION |
                   Errors.COORDINATOR_LOAD_IN_PROGRESS |
                   Errors.COORDINATOR_NOT_AVAILABLE |
                   Errors.NOT_COORDINATOR => Some(new NotEnoughReplicasException(
                s"Unable to verify the partition has been added to the transaction. Underlying error: ${error.toString}"))
              case Errors.CONCURRENT_TRANSACTIONS =>
                if (!transactionSupportedOperation.supportsEpochBump) {
                  Some(new NotEnoughReplicasException(
                    s"Unable to verify the partition has been added to the transaction. Underlying error: ${error.toString}"))
                } else {
                  // Don't convert the Concurrent Transaction exception for TV2. Because the error is very common during
                  // the transaction commit phase. Returning Concurrent Transaction is less confusing to the client.
                  None
                }
              case _ => None
            }
          new TopicIdPartition(topicIds.getOrElse(topicPartition.topic(), Uuid.ZERO_UUID), topicPartition) -> LogAppendResult(
            LogAppendInfo.UNKNOWN_LOG_APPEND_INFO,
            Some(customException.getOrElse(error.exception)),
            hasCustomErrorMessage = customException.isDefined
          )
      }
      val entriesWithoutErrorsPerPartition = entriesPerPartition.filter { case (key, _) => !errorResults.contains(key) }

      val preAppendPartitionResponses = buildProducePartitionStatus(errorResults).map { case (k, status) => k -> status.responseStatus }

      def newResponseCallback(responses: Map[TopicIdPartition, PartitionResponse]): Unit = {
        responseCallback(preAppendPartitionResponses ++ responses)
      }

      appendRecords(
        timeout = timeout,
        requiredAcks = requiredAcks,
        internalTopicsAllowed = internalTopicsAllowed,
        origin = AppendOrigin.CLIENT,
        entriesPerPartition = entriesWithoutErrorsPerPartition,
        responseCallback = newResponseCallback,
        recordValidationStatsCallback = recordValidationStatsCallback,
        requestLocal = newRequestLocal,
        verificationGuards = verificationGuards
      )
    }

    if (transactionalProducerInfo.size < 1) {
      postVerificationCallback(
        requestLocal,
        (Map.empty[TopicPartition, Errors], Map.empty[TopicPartition, VerificationGuard])
      )
      return
    }

    // Wrap the callback to be handled on an arbitrary request handler thread
    // when transaction verification is complete. The request local passed in
    // is only used when the callback is executed immediately.
    val wrappedPostVerificationCallback = KafkaRequestHandler.wrapAsyncCallback(
      postVerificationCallback,
      requestLocal
    )

    val retryTimeoutMs = Math.min(addPartitionsToTxnConfig.addPartitionsToTxnRetryBackoffMaxMs(), config.requestTimeoutMs)
    val addPartitionsRetryBackoffMs = addPartitionsToTxnConfig.addPartitionsToTxnRetryBackoffMs()
    val startVerificationTimeMs = time.milliseconds

    def maybeRetryOnConcurrentTransactions(results: (Map[TopicPartition, Errors], Map[TopicPartition, VerificationGuard])): Unit = {
      if (time.milliseconds() - startVerificationTimeMs >= retryTimeoutMs) {
        // We've exceeded the retry timeout, so just call the callback with whatever results we have
        wrappedPostVerificationCallback(results)
      } else if (results._1.values.exists(_ == Errors.CONCURRENT_TRANSACTIONS)) {
        // Retry the verification with backoff
        scheduler.scheduleOnce("retry-add-partitions-to-txn", () => {
          maybeSendPartitionsToTransactionCoordinator(
            topicPartitionBatchInfo,
            transactionalId,
            transactionalProducerInfo.head._1,
            transactionalProducerInfo.head._2,
            maybeRetryOnConcurrentTransactions,
            transactionSupportedOperation
          )
        }, addPartitionsRetryBackoffMs * 1L)
      } else {
        // We don't have concurrent transaction errors, so just call the callback with the results
        wrappedPostVerificationCallback(results)
      }
    }

    maybeSendPartitionsToTransactionCoordinator(
      topicPartitionBatchInfo,
      transactionalId,
      transactionalProducerInfo.head._1,
      transactionalProducerInfo.head._2,
      // If we add partition directly from produce request,
      // we should retry on concurrent transaction error here because:
      //  - the produce backoff adds too much delay
      //  - the produce request is expensive to retry
      if (transactionSupportedOperation.supportsEpochBump) maybeRetryOnConcurrentTransactions else wrappedPostVerificationCallback,
      transactionSupportedOperation
    )
  }

  private def buildProducePartitionStatus(
    results: Map[TopicIdPartition, LogAppendResult]
  ): Map[TopicIdPartition, ProducePartitionStatus] = {
    results.map { case (topicIdPartition, result) =>
      topicIdPartition -> ProducePartitionStatus(
        result.info.lastOffset + 1, // required offset
        new PartitionResponse(
          result.error,
          result.info.firstOffset,
          result.info.logAppendTime,
          result.info.logStartOffset,
          result.info.recordErrors,
          result.errorMessage
        )
      )
    }
  }

  private def addCompletePurgatoryAction(
    actionQueue: ActionQueue,
    appendResults: Map[TopicIdPartition, LogAppendResult]
  ): Unit = {
    actionQueue.add {
      () => appendResults.foreach { case (topicIdPartition, result) =>
        val requestKey = new TopicPartitionOperationKey(topicIdPartition.topicPartition)
        result.info.leaderHwChange match {
          case LeaderHwChange.INCREASED =>
            // some delayed operations may be unblocked after HW changed
            delayedProducePurgatory.checkAndComplete(requestKey)
            delayedFetchPurgatory.checkAndComplete(requestKey)
            delayedDeleteRecordsPurgatory.checkAndComplete(requestKey)
            if (topicIdPartition.topicId != Uuid.ZERO_UUID) delayedShareFetchPurgatory.checkAndComplete(new DelayedShareFetchPartitionKey(
              topicIdPartition.topicId, topicIdPartition.partition))
          case LeaderHwChange.SAME =>
            // probably unblock some follower fetch requests since log end offset has been updated
            delayedFetchPurgatory.checkAndComplete(requestKey)
          case LeaderHwChange.NONE =>
          // nothing
        }
      }
    }
  }

  private def maybeAddDelayedProduce(
    requiredAcks: Short,
    timeoutMs: Long,
    entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
    initialAppendResults: Map[TopicIdPartition, LogAppendResult],
    initialProduceStatus: Map[TopicIdPartition, ProducePartitionStatus],
    responseCallback: Map[TopicIdPartition, PartitionResponse] => Unit,
  ): Unit = {
    if (delayedProduceRequestRequired(requiredAcks, entriesPerPartition, initialAppendResults)) {
      // create delayed produce operation
      val produceMetadata = ProduceMetadata(requiredAcks, initialProduceStatus)
      val delayedProduce = new DelayedProduce(timeoutMs, produceMetadata, this, responseCallback)

      // create a list of (topic, partition) pairs to use as keys for this delayed produce operation
      val producerRequestKeys = entriesPerPartition.keys.map(new TopicPartitionOperationKey(_)).toList

      // try to complete the request immediately, otherwise put it into the purgatory
      // this is because while the delayed produce operation is being created, new
      // requests may arrive and hence make this operation completable.
      delayedProducePurgatory.tryCompleteElseWatch(delayedProduce, producerRequestKeys.asJava)
    } else {
      // we can respond immediately
      val produceResponseStatus = initialProduceStatus.map { case (k, status) => k -> status.responseStatus }
      responseCallback(produceResponseStatus)
    }
  }

  private def sendInvalidRequiredAcksResponse(
    entries: Map[TopicIdPartition, MemoryRecords],
    responseCallback: Map[TopicIdPartition, PartitionResponse] => Unit): Unit = {
    // If required.acks is outside accepted range, something is wrong with the client
    // Just return an error and don't handle the request at all
    val responseStatus = entries.map { case (topicIdPartition, _) =>
      topicIdPartition -> new PartitionResponse(
        Errors.INVALID_REQUIRED_ACKS,
        LogAppendInfo.UNKNOWN_LOG_APPEND_INFO.firstOffset,
        RecordBatch.NO_TIMESTAMP,
        LogAppendInfo.UNKNOWN_LOG_APPEND_INFO.logStartOffset
      )
    }
    responseCallback(responseStatus)
  }

  /**
   *
   * @param topicPartition                                    the topic partition to maybe verify or add
   * @param transactionalId               the transactional id for the transaction
   * @param producerId                    the producer id for the producer writing to the transaction
   * @param producerEpoch                 the epoch of the producer writing to the transaction
   * @param baseSequence                  the base sequence of the first record in the batch we are trying to append
   * @param callback                      the method to execute once the verification is either completed or returns an error
   * @param transactionSupportedOperation determines the supported operation based on the client's Request API version
   *
   *                                                          If this is the first time a partition appears in a transaction, it must be verified or added to the partition depending on the
   *                                                          transactionSupported operation.
   *                                                          If verifying, when the verification returns, the callback will be supplied the error if it exists or Errors.NONE.
   * If the verification guard exists, it will also be supplied. Otherwise the SENTINEL verification guard will be returned.
   * This guard can not be used for verification and any appends that attempt to use it will fail.
   *
   *                                                          If adding, the callback will be supplied the error if it exists or Errors.NONE.
   */
  def maybeSendPartitionToTransactionCoordinator(
    topicPartition: TopicPartition,
    transactionalId: String,
    producerId: Long,
    producerEpoch: Short,
    baseSequence: Int,
    callback: ((Errors, VerificationGuard)) => Unit,
    transactionSupportedOperation: TransactionSupportedOperation
  ): Unit = {
    def generalizedCallback(results: (Map[TopicPartition, Errors], Map[TopicPartition, VerificationGuard])): Unit = {
      val (preAppendErrors, verificationGuards) = results
      callback((
        preAppendErrors.getOrElse(topicPartition, Errors.NONE),
        verificationGuards.getOrElse(topicPartition, VerificationGuard.SENTINEL)
      ))
    }

    maybeSendPartitionsToTransactionCoordinator(
      Map(topicPartition -> baseSequence),
      transactionalId,
      producerId,
      producerEpoch,
      generalizedCallback,
      transactionSupportedOperation
    )
  }

  /**
   *
   * @param topicPartitionBatchInfo                         the topic partitions to maybe verify or add mapped to the base sequence of their first record batch
   * @param transactionalId                 the transactional id for the transaction
   * @param producerId                      the producer id for the producer writing to the transaction
   * @param producerEpoch                   the epoch of the producer writing to the transaction
   * @param callback                        the method to execute once the verification is either completed or returns an error
   * @param transactionSupportedOperation   determines the supported operation based on the client's Request API version
   *
   *                                                        If this is the first time the partitions appear in a transaction, they must be verified or added to the partition depending on the
   *                                                        transactionSupported operation.
   *                                                        If verifying, when the verification returns, the callback will be supplied the errors per topic partition if there were errors.
   * The callback will also be supplied the verification guards per partition if they exist. It is possible to have an
   * error and a verification guard for a topic partition if the topic partition was unable to be verified by the transaction
   * coordinator. Transaction coordinator errors are mapped to append-friendly errors.
   *
   *                                                        If adding, the callback will be e supplied the errors per topic partition if there were errors.
   */
  private def maybeSendPartitionsToTransactionCoordinator(
    topicPartitionBatchInfo: Map[TopicPartition, Int],
    transactionalId: String,
    producerId: Long,
    producerEpoch: Short,
    callback: ((Map[TopicPartition, Errors], Map[TopicPartition, VerificationGuard])) => Unit,
    transactionSupportedOperation: TransactionSupportedOperation
  ): Unit = {
    def transactionPartitionVerificationEnable = {
      new TransactionLogConfig(config).transactionPartitionVerificationEnable
    }
    // Skip verification if the request is not transactional or transaction verification is disabled.
    if (transactionalId == null
      || addPartitionsToTxnManager.isEmpty
      || (!transactionSupportedOperation.supportsEpochBump && !transactionPartitionVerificationEnable)
    ) {
      callback((Map.empty[TopicPartition, Errors], Map.empty[TopicPartition, VerificationGuard]))
      return
    }

    val verificationGuards = mutable.Map[TopicPartition, VerificationGuard]()
    val errors = mutable.Map[TopicPartition, Errors]()

    topicPartitionBatchInfo.map { case (topicPartition, baseSequence) =>
      val errorOrGuard = maybeStartTransactionVerificationForPartition(
        topicPartition,
        producerId,
        producerEpoch,
        baseSequence,
        transactionSupportedOperation.supportsEpochBump
      )

      errorOrGuard match {
        case Left(error) => errors.put(topicPartition, error)
        case Right(verificationGuard) => if (verificationGuard != VerificationGuard.SENTINEL)
          verificationGuards.put(topicPartition, verificationGuard)
      }
    }

    if (verificationGuards.isEmpty) {
      callback((errors.toMap, Map.empty[TopicPartition, VerificationGuard]))
      return
    }

    def invokeCallback(
      verificationErrors: java.util.Map[TopicPartition, Errors]
    ): Unit = {
      callback((errors ++ verificationErrors.asScala, verificationGuards.toMap))
    }

    addPartitionsToTxnManager.foreach(_.addOrVerifyTransaction(
      transactionalId,
      producerId,
      producerEpoch,
      verificationGuards.keys.toSeq.asJava,
      invokeCallback,
      transactionSupportedOperation
    ))

  }

  private def maybeStartTransactionVerificationForPartition(
    topicPartition: TopicPartition,
    producerId: Long,
    producerEpoch: Short,
    baseSequence: Int,
    supportsEpochBump: Boolean
  ): Either[Errors, VerificationGuard] = {
    try {
      val verificationGuard = getPartitionOrException(topicPartition)
        .maybeStartTransactionVerification(producerId, baseSequence, producerEpoch, supportsEpochBump)
      Right(verificationGuard)
    } catch {
      case e: Exception =>
        Left(Errors.forException(e))
    }
  }

  /**
   * Delete records on leader replicas of the partition, and wait for delete records operation be propagated to other replicas;
   * the callback function will be triggered either when timeout or logStartOffset of all live replicas have reached the specified offset
   */
  private def deleteRecordsOnLocalLog(offsetPerPartition: Map[TopicPartition, Long], allowInternalTopicDeletion: Boolean): Map[TopicPartition, LogDeleteRecordsResult] = {
    trace("Delete records on local logs to offsets [%s]".format(offsetPerPartition))
    offsetPerPartition.map { case (topicPartition, requestedOffset) =>
      // reject delete records operation for internal topics unless allowInternalTopicDeletion is true
      if (Topic.isInternal(topicPartition.topic) && !allowInternalTopicDeletion) {
        (topicPartition, LogDeleteRecordsResult(-1L, -1L, Some(new InvalidTopicException(s"Cannot delete records of internal topic ${topicPartition.topic}"))))
      } else {
        try {
          val partition = getPartitionOrException(topicPartition)
          val logDeleteResult = partition.deleteRecordsOnLeader(requestedOffset)
          (topicPartition, logDeleteResult)
        } catch {
          case e@ (_: UnknownTopicOrPartitionException |
                   _: NotLeaderOrFollowerException |
                   _: OffsetOutOfRangeException |
                   _: PolicyViolationException |
                   _: KafkaStorageException) =>
            (topicPartition, LogDeleteRecordsResult(-1L, -1L, Some(e)))
          case t: Throwable =>
            error("Error processing delete records operation on partition %s".format(topicPartition), t)
            (topicPartition, LogDeleteRecordsResult(-1L, -1L, Some(t)))
        }
      }
    }
  }

  // If there exists a topic partition that meets the following requirement,
  // we need to put a delayed DeleteRecordsRequest and wait for the delete records operation to complete
  //
  // 1. the delete records operation on this partition is successful
  // 2. low watermark of this partition is smaller than the specified offset
  private def delayedDeleteRecordsRequired(localDeleteRecordsResults: Map[TopicPartition, LogDeleteRecordsResult]): Boolean = {
    localDeleteRecordsResults.exists{ case (_, deleteRecordsResult) =>
      deleteRecordsResult.exception.isEmpty && deleteRecordsResult.lowWatermark < deleteRecordsResult.requestedOffset
    }
  }

  /**
   * For each pair of partition and log directory specified in the map, if the partition has already been created on
   * this broker, move its log files to the specified log directory. Otherwise, record the pair in the memory so that
   * the partition will be created in the specified log directory when broker receives LeaderAndIsrRequest for the partition later.
   */
  def alterReplicaLogDirs(partitionDirs: Map[TopicPartition, String]): Map[TopicPartition, Errors] = {
    replicaStateChangeLock synchronized {
      partitionDirs.map { case (topicPartition, destinationDir) =>
        try {
          /* If the topic name is exceptionally long, we can't support altering the log directory.
           * See KAFKA-4893 for details.
           * TODO: fix this by implementing topic IDs. */
          if (UnifiedLog.logFutureDirName(topicPartition).length > 255)
            throw new InvalidTopicException("The topic name is too long.")
          if (!logManager.isLogDirOnline(destinationDir))
            throw new KafkaStorageException(s"Log directory $destinationDir is offline")

          getPartition(topicPartition) match {
            case HostedPartition.Online(partition) =>
              // Stop current replica movement if the destinationDir is different from the existing destination log directory
              if (partition.futureReplicaDirChanged(destinationDir)) {
                replicaAlterLogDirsManager.removeFetcherForPartitions(Set(topicPartition))
                partition.removeFutureLocalReplica()
              }
            case HostedPartition.Offline(_) =>
              throw new KafkaStorageException(s"Partition $topicPartition is offline")

            case HostedPartition.None => // Do nothing
          }

          // If the log for this partition has not been created yet:
          // 1) Record the destination log directory in the memory so that the partition will be created in this log directory
          //    when broker receives LeaderAndIsrRequest for this partition later.
          // 2) Respond with NotLeaderOrFollowerException for this partition in the AlterReplicaLogDirsResponse
          logManager.maybeUpdatePreferredLogDir(topicPartition, destinationDir)

          // throw NotLeaderOrFollowerException if replica does not exist for the given partition
          val partition = getPartitionOrException(topicPartition)
          val log = partition.localLogOrException
          val topicId = log.topicId

          // If the destinationLDir is different from the current log directory of the replica:
          // - If there is no offline log directory, create the future log in the destinationDir (if it does not exist) and
          //   start ReplicaAlterDirThread to move data of this partition from the current log to the future log
          // - Otherwise, return KafkaStorageException. We do not create the future log while there is offline log directory
          //   so that we can avoid creating future log for the same partition in multiple log directories.
          val highWatermarkCheckpoints = new LazyOffsetCheckpoints(this.highWatermarkCheckpoints.asJava)
          if (partition.maybeCreateFutureReplica(destinationDir, highWatermarkCheckpoints)) {
            val futureLog = futureLocalLogOrException(topicPartition)
            logManager.abortAndPauseCleaning(topicPartition)

            val initialFetchState = InitialFetchState(topicId.toScala, new BrokerEndPoint(config.brokerId, "localhost", -1),
              partition.getLeaderEpoch, futureLog.highWatermark)
            replicaAlterLogDirsManager.addFetcherForPartitions(Map(topicPartition -> initialFetchState))
          }

          (topicPartition, Errors.NONE)
        } catch {
          case e@(_: InvalidTopicException |
                  _: LogDirNotFoundException |
                  _: ReplicaNotAvailableException |
                  _: KafkaStorageException) =>
            warn(s"Unable to alter log dirs for $topicPartition", e)
            (topicPartition, Errors.forException(e))
          case e: NotLeaderOrFollowerException =>
            // Retaining REPLICA_NOT_AVAILABLE exception for ALTER_REPLICA_LOG_DIRS for compatibility
            warn(s"Unable to alter log dirs for $topicPartition", e)
            (topicPartition, Errors.REPLICA_NOT_AVAILABLE)
          case t: Throwable =>
            error("Error while changing replica dir for partition %s".format(topicPartition), t)
            (topicPartition, Errors.forException(t))
        }
      }
    }
  }

  /*
   * Get the LogDirInfo for the specified list of partitions.
   *
   * Each LogDirInfo specifies the following information for a given log directory:
   * 1) Error of the log directory, e.g. whether the log is online or offline
   * 2) size and lag of current and future logs for each partition in the given log directory. Only logs of the queried partitions
   *    are included. There may be future logs (which will replace the current logs of the partition in the future) on the broker after KIP-113 is implemented.
   */
  def describeLogDirs(partitions: Set[TopicPartition]): util.List[DescribeLogDirsResponseData.DescribeLogDirsResult] = {
    val logsByDir = logManager.allLogs.groupBy(log => log.parentDir)

    config.logDirs.stream().distinct().map(logDir => {
      val file = Paths.get(logDir)
      val absolutePath = file.toAbsolutePath.toString
      try {
        if (!logManager.isLogDirOnline(absolutePath))
          throw new KafkaStorageException(s"Log directory $absolutePath is offline")

        val fileStore = Files.getFileStore(file)
        val totalBytes = adjustForLargeFileSystems(fileStore.getTotalSpace)
        val usableBytes = adjustForLargeFileSystems(fileStore.getUsableSpace)
        val topicInfos = logsByDir.get(absolutePath) match {
          case Some(logs) =>
            logs.groupBy(_.topicPartition.topic).map { case (topic, logs) =>
              new DescribeLogDirsResponseData.DescribeLogDirsTopic().setName(topic).setPartitions(
                logs.filter { log =>
                  partitions.contains(log.topicPartition)
                }.map { log =>
                  new DescribeLogDirsResponseData.DescribeLogDirsPartition()
                    .setPartitionSize(log.size)
                    .setPartitionIndex(log.topicPartition.partition)
                    .setOffsetLag(getLogEndOffsetLag(log.topicPartition, log.logEndOffset, log.isFuture))
                    .setIsFutureKey(log.isFuture)
                }.toList.asJava)
            }.filterNot(_.partitions().isEmpty).toList.asJava
          case None =>
            Collections.emptyList[DescribeLogDirsTopic]()
        }

        val describeLogDirsResult = new DescribeLogDirsResponseData.DescribeLogDirsResult()
          .setLogDir(absolutePath).setTopics(topicInfos)
          .setErrorCode(Errors.NONE.code)
          .setTotalBytes(totalBytes).setUsableBytes(usableBytes)
        if (!topicInfos.isEmpty)
          describeLogDirsResult.setTopics(topicInfos)
        describeLogDirsResult

      } catch {
        case e: KafkaStorageException =>
          warn("Unable to describe replica dirs for %s".format(absolutePath), e)
          new DescribeLogDirsResponseData.DescribeLogDirsResult()
            .setLogDir(absolutePath)
            .setErrorCode(Errors.KAFKA_STORAGE_ERROR.code)
        case t: Throwable =>
          error(s"Error while describing replica in dir $absolutePath", t)
          new DescribeLogDirsResponseData.DescribeLogDirsResult()
            .setLogDir(absolutePath)
            .setErrorCode(Errors.forException(t).code)
      }
    }).collect(Collectors.toList[DescribeLogDirsResponseData.DescribeLogDirsResult]())
  }

  // See: https://bugs.openjdk.java.net/browse/JDK-8162520
  private def adjustForLargeFileSystems(space: Long): Long = {
    if (space < 0)
      return Long.MaxValue
    space
  }

  def getLogEndOffsetLag(topicPartition: TopicPartition, logEndOffset: Long, isFuture: Boolean): Long = {
    localLog(topicPartition) match {
      case Some(log) =>
        if (isFuture)
          log.logEndOffset - logEndOffset
        else
          math.max(log.highWatermark - logEndOffset, 0)
      case None =>
        // return -1L to indicate that the LEO lag is not available if the replica is not created or is offline
        DescribeLogDirsResponse.INVALID_OFFSET_LAG
    }
  }

  def deleteRecords(timeout: Long,
                    offsetPerPartition: Map[TopicPartition, Long],
                    responseCallback: Map[TopicPartition, DeleteRecordsPartitionResult] => Unit,
                    allowInternalTopicDeletion: Boolean = false): Unit = {

    // While the classic-to-diskless switch of a partition is pending or in phase 1, only DeleteRecords can
    // move its log start offset: remote retention waits for the control plane to store the remote log start,
    // which doesn't happen while the leader still uploads the classic prefix. The followers stop fetching at
    // the seal, so they would never learn a new log start offset, and the metadata routing sends consumers to
    // them. So the broker rejects the request.
    val (rejectedDuringSwitch, remainingOffsets) =
      ReplicaManager.rejectDeleteRecordsDuringSwitch(offsetPerPartition, _inklessMetadataView)
    if (rejectedDuringSwitch.nonEmpty) {
      info(s"Rejecting DeleteRecords for ${rejectedDuringSwitch.keys.mkString(", ")}: the classic-to-diskless switch " +
        "of these partitions is pending or in phase 1")
      if (remainingOffsets.isEmpty) {
        responseCallback(rejectedDuringSwitch)
        return
      }
    }
    // Adds the rejected partitions to the response once the other partitions finish.
    val effectiveCallback: Map[TopicPartition, DeleteRecordsPartitionResult] => Unit =
      if (rejectedDuringSwitch.isEmpty) responseCallback
      else response => responseCallback(response ++ rejectedDuringSwitch)

    val disklessStartOffsetPerPartition = remainingOffsets.keys.flatMap { topicPartition =>
      if (_inklessMetadataView.isDisklessTopic(topicPartition.topic)) {
        Some(topicPartition -> _inklessMetadataView.getClassicToDisklessStartOffset(topicPartition))
      } else {
        None
      }
    }.toMap
    val disklessDeleteRecordsRequested = disklessStartOffsetPerPartition.nonEmpty

    val failedDisklessDeleteRecords = mutable.Map.empty[TopicPartition, DeleteRecordsPartitionResult]
    failedDisklessDeleteRecords ++= (if (disklessDeleteRecordsRequested && inklessDeleteRecordsInterceptor.isEmpty) {
      error(s"Cannot delete records from diskless partitions ${disklessStartOffsetPerPartition.keys.mkString(", ")}: DeleteRecordsInterceptor is not enabled")
      disklessStartOffsetPerPartition.keys.map { topicPartition =>
        topicPartition -> new DeleteRecordsPartitionResult()
          .setPartitionIndex(topicPartition.partition)
          .setLowWatermark(DeleteRecordsResponse.INVALID_LOW_WATERMARK)
          .setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code)
      }.toMap
    } else {
      Map.empty[TopicPartition, DeleteRecordsPartitionResult]
    })

    val localOffsetPerPartition = mutable.Map.empty[TopicPartition, Long]
    val disklessOffsetPerPartition = mutable.Map.empty[TopicPartition, Long]
    val hybridDisklessPartitions = mutable.Set.empty[TopicPartition]

    if (disklessDeleteRecordsRequested) {
      remainingOffsets.filterNot { case (topicPartition, _) =>
        failedDisklessDeleteRecords.contains(topicPartition)
      }.foreach { case (topicPartition, requestedOffset) =>
        disklessStartOffsetPerPartition.get(topicPartition) match {
          case Some(classicToDisklessStartOffset) if classicToDisklessStartOffset >= 0 =>
            // partition switched from classic to diskless
            val needsDisklessDelete = requestedOffset == DeleteRecordsRequest.HIGH_WATERMARK ||
              requestedOffset > classicToDisklessStartOffset
            val localOffset = if (needsDisklessDelete && requestedOffset != DeleteRecordsRequest.HIGH_WATERMARK) {
              switchedLocalDeleteOffset(topicPartition, requestedOffset, classicToDisklessStartOffset)
            } else {
              requestedOffset
            }
            localOffsetPerPartition += topicPartition -> localOffset
            if (needsDisklessDelete) {
              disklessOffsetPerPartition += topicPartition -> requestedOffset
              hybridDisklessPartitions += topicPartition
            }
          case Some(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING) =>
            // The record that starts the switch arrived after the check at the start of this method.
            info(s"Rejecting DeleteRecords for $topicPartition: the classic-to-diskless switch of this partition is pending")
            failedDisklessDeleteRecords += topicPartition -> new DeleteRecordsPartitionResult()
              .setPartitionIndex(topicPartition.partition)
              .setLowWatermark(DeleteRecordsResponse.INVALID_LOW_WATERMARK)
              .setErrorCode(Errors.INVALID_REQUEST.code)
          case Some(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
            if config.disklessRemoteStorageConsolidationEnabled &&
              _inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic) =>
            getPartitionOrError(topicPartition) match {
              case Right(partition) =>
                partition.log match {
                  case Some(log) =>
                    // consolidating diskless partition with local data
                    val localLogEndOffset = log.logEndOffset
                    val needsDisklessDelete = requestedOffset == DeleteRecordsRequest.HIGH_WATERMARK ||
                      requestedOffset > localLogEndOffset
                    val localOffset = if (needsDisklessDelete && requestedOffset != DeleteRecordsRequest.HIGH_WATERMARK) {
                      localLogEndOffset
                    } else {
                      requestedOffset
                    }
                    localOffsetPerPartition += topicPartition -> localOffset
                    if (needsDisklessDelete) {
                      disklessOffsetPerPartition += topicPartition -> requestedOffset
                      hybridDisklessPartitions += topicPartition
                    }
                  case None =>
                    // consolidating partition has no local log, so only diskless data can be deleted
                    disklessOffsetPerPartition += topicPartition -> requestedOffset
                }
              case Left(error) =>
                // cannot inspect the local log, no local component to delete, treat as pure-diskless
                disklessOffsetPerPartition += topicPartition -> requestedOffset
                warn(s"Cannot find local partition for consolidating diskless topic " +
                  s"${topicPartition}, routing delete exclusively to diskless. Error: $error")
            }
          case Some(_) =>
            // pure-diskless partition
            disklessOffsetPerPartition += topicPartition -> requestedOffset
          case None =>
            // classic partition
            localOffsetPerPartition += topicPartition -> requestedOffset
        }
      }
    } else {
      // No diskless partitions are present, so keep the existing local delete path.
      localOffsetPerPartition ++= remainingOffsets
    }

    // Convert to immutable before passing to the async closure to prevent accidental mutation.
    val immutableDisklessOffsets = disklessOffsetPerPartition.toMap
    val immutableHybridPartitions = hybridDisklessPartitions.toSet
    val immutableFailedDisklessDeleteRecords = failedDisklessDeleteRecords.toMap

    // Report the cross-tier earliest of successfully-deleted consolidating diskless partitions to the
    // control plane and use it as their low watermark, so any broker (leader or the follower the
    // metadata transformer routes clients to) returns the same value as ListOffsets(EARLIEST).
    def finalizeCrossTierAndRespond(response: Map[TopicPartition, DeleteRecordsPartitionResult]): Unit = {
      val advanced = advanceCrossTierEarliestForDeleteRecords(response, remainingOffsets)
      if (advanced.isEmpty) {
        effectiveCallback(response)
      } else {
        effectiveCallback(response.map { case (topicPartition, result) =>
          topicPartition -> advanced.getOrElse(topicPartition, result)
        })
      }
    }

    def maybeDeleteFromDiskless(localResponse: Map[TopicPartition, DeleteRecordsPartitionResult]): Unit = {
      // Keep pure diskless partitions and only the hybrid partitions whose local phase succeeded.
      val disklessOffsetsAfterLocalDelete = immutableDisklessOffsets.filterNot { case (topicPartition, _) =>
        immutableHybridPartitions.contains(topicPartition) &&
          localResponse.get(topicPartition).exists(_.errorCode != Errors.NONE.code)
      }
      if (disklessOffsetsAfterLocalDelete.isEmpty) {
        finalizeCrossTierAndRespond(localResponse ++ immutableFailedDisklessDeleteRecords)
      } else {
        inklessDeleteRecordsInterceptor.get.intercept(
          disklessOffsetsAfterLocalDelete.view.mapValues(java.lang.Long.valueOf).toMap.asJava,
          r => finalizeCrossTierAndRespond(localResponse ++ immutableFailedDisklessDeleteRecords ++ r.asScala))
      }
    }

    if (localOffsetPerPartition.isEmpty) {
      maybeDeleteFromDiskless(Map.empty)
      return
    }

    val timeBeforeLocalDeleteRecords = time.milliseconds
    val localDeleteRecordsResults = deleteRecordsOnLocalLog(localOffsetPerPartition, allowInternalTopicDeletion)
    debug("Delete records on local log in %d ms".format(time.milliseconds - timeBeforeLocalDeleteRecords))

    // Consolidating diskless partitions (born-consolidating or switched-with-remote-storage) do not
    // replicate their local consolidated log to followers, so their DeleteRecords completion must NOT
    // wait on the ISR low watermark (Partition.lowWatermarkIfLeader), which is pinned at the followers'
    // frozen, pre-switch logStartOffset. Their earliest is instead reported from the control plane in
    // finalizeCrossTierAndRespond; only classic partitions keep the ISR-gated delayed operation. The
    // local leg above still ran to drive the leader's RemoteLogManager physical deletion of remote
    // segments.
    // A partition that this request classified as classic keeps the wait, even if the record that starts its
    // switch arrived since: its followers still fetch, and they must learn the new log start offset.
    val (crossTierResults, classicResults) = localDeleteRecordsResults.partition { case (topicPartition, _) =>
      disklessStartOffsetPerPartition.contains(topicPartition) &&
        _inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic)
    }

    val crossTierResponseStatus = crossTierResults.map { case (topicPartition, result) =>
      topicPartition -> new DeleteRecordsPartitionResult()
        .setLowWatermark(result.lowWatermark)
        .setErrorCode(result.error.code)
        .setPartitionIndex(topicPartition.partition)
    }

    val deleteRecordsStatus = classicResults.map { case (topicPartition, result) =>
      topicPartition ->
        new DeleteRecordsPartitionStatus(
          result.requestedOffset, // requested offset
          new DeleteRecordsPartitionResult()
            .setLowWatermark(result.lowWatermark)
            .setErrorCode(result.error.code)
            .setPartitionIndex(topicPartition.partition)) // response status
    }

    if (delayedDeleteRecordsRequired(classicResults)) {
      def onAcks(topicPartition: TopicPartition, status: DeleteRecordsPartitionStatus): Unit = {
        val (lowWatermarkReached, error, lw) = getPartition(topicPartition) match {
          case HostedPartition.Online(partition) =>
            partition.leaderLogIfLocal match {
              case Some(_) =>
                val leaderLW = partition.lowWatermarkIfLeader
                (leaderLW >= status.requiredOffset, Errors.NONE, leaderLW)
              case None =>
                (false, Errors.NOT_LEADER_OR_FOLLOWER, DeleteRecordsResponse.INVALID_LOW_WATERMARK)
            }

          case HostedPartition.Offline(_) =>
            (false, Errors.KAFKA_STORAGE_ERROR, DeleteRecordsResponse.INVALID_LOW_WATERMARK)

          case HostedPartition.None =>
            (false, Errors.UNKNOWN_TOPIC_OR_PARTITION, DeleteRecordsResponse.INVALID_LOW_WATERMARK)
        }
        if (error != Errors.NONE || lowWatermarkReached) {
          status.setAcksPending(false)
          status.responseStatus.setErrorCode(error.code)
          status.responseStatus.setLowWatermark(lw)
        }
      }
      // create delayed delete records operation
      val delayedDeleteRecords = new DelayedDeleteRecords(timeout, deleteRecordsStatus.asJava, onAcks,
        response => maybeDeleteFromDiskless(response.asScala ++ crossTierResponseStatus))

      // create a list of (topic, partition) pairs to use as keys for this delayed delete records operation
      val deleteRecordsRequestKeys = classicResults.keys.map(new TopicPartitionOperationKey(_)).toList

      // try to complete the request immediately, otherwise put it into the purgatory
      // this is because while the delayed delete records operation is being created, new
      // requests may arrive and hence make this operation completable.
      delayedDeleteRecordsPurgatory.tryCompleteElseWatch(delayedDeleteRecords, deleteRecordsRequestKeys.asJava)
    } else {
      // we can respond immediately
      val deleteRecordsResponseStatus = deleteRecordsStatus.map { case (k, status) => k -> status.responseStatus }
      maybeDeleteFromDiskless(deleteRecordsResponseStatus ++ crossTierResponseStatus)
    }
  }

  /**
   * Returns the offset that the local leg of a switched partition deletes up to when `requestedOffset`
   * lies past the seal.
   *
   * A consolidating leader's local log holds `[seal, highWatermark)`, and consumer fetches are gated
   * only by the local log start, so cutting at the seal would keep serving deleted records. The local
   * log start can't pass the high watermark, so the result is capped there.
   */
  private def switchedLocalDeleteOffset(topicPartition: TopicPartition,
                                        requestedOffset: Long,
                                        classicToDisklessStartOffset: Long): Long = {
    val localHighWatermark = getPartitionOrError(topicPartition).toOption
      .flatMap(_.log)
      .map(_.highWatermark)
      .getOrElse(classicToDisklessStartOffset)
    Math.max(classicToDisklessStartOffset, Math.min(requestedOffset, localHighWatermark))
  }

  /**
   * For every successfully-deleted consolidating diskless partition in `response`, advance the
   * control-plane cross-tier earliest (`remote_log_start_offset`) to the requested delete offset and
   * return a replacement result whose low watermark is the stored value. A delete below the current
   * `EARLIEST` leaves it unchanged. `EARLIEST` is
   * `COALESCE(remote_log_start_offset, log_start_offset)`, so reporting the just-advanced (non-null)
   * `remote_log_start_offset` keeps the DeleteRecords low watermark and a subsequent
   * `ListOffsets(EARLIEST)` in agreement on every broker.
   *
   * Physical deletion is unchanged: the diskless WAL objects are freed by `delete_records_v1` +
   * `FileCleaner`, and the remote-tier segments by the leader's `RemoteLogManager` (driven by the
   * leader's local `logStartOffset`); this method only moves the logical earliest pointer.
   *
   * Returns the replacement results keyed by partition (empty when nothing applies). The control-plane
   * call is synchronous; `DeleteRecords` is an infrequent admin operation.
   */
  private def advanceCrossTierEarliestForDeleteRecords(
    response: Map[TopicPartition, DeleteRecordsPartitionResult],
    offsetPerPartition: Map[TopicPartition, Long]
  ): Map[TopicPartition, DeleteRecordsPartitionResult] = {
    val sharedState = inklessSharedState.orNull
    if (sharedState == null) {
      return Map.empty
    }

    // Convert each delete offset: use the requested offset, or the leg's returned low watermark when
    // the request was HIGH_WATERMARK (which always reaches the WAL, so the diskless leg ran).
    val requests = new java.util.ArrayList[AdvanceCrossTierLogStartOffsetRequest]()
    val partitionsInOrder = mutable.ArrayBuffer.empty[TopicPartition]
    response.foreach { case (topicPartition, result) =>
      // Non-consolidating partitions and errors will be skipped here as they're handled in the caller
      // finalizeCrossTierAndRespond by returning their original response.
      if (result.errorCode == Errors.NONE.code &&
        _inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic)) {
        val requested = offsetPerPartition.getOrElse(topicPartition, DeleteRecordsRequest.HIGH_WATERMARK)
        val convertedOffset = if (requested == DeleteRecordsRequest.HIGH_WATERMARK) result.lowWatermark else requested
        val topicId = _inklessMetadataView.getTopicId(topicPartition.topic)
        if (convertedOffset >= 0 && topicId != null && !topicId.equals(Uuid.ZERO_UUID)) {
          partitionsInOrder += topicPartition
          requests.add(new AdvanceCrossTierLogStartOffsetRequest(topicId, topicPartition.partition, convertedOffset))
        }
      }
    }

    if (requests.isEmpty) {
      return Map.empty
    }

    try {
      val responses = sharedState.controlPlane().advanceCrossTierLogStartOffset(requests)
      val replacements = mutable.Map.empty[TopicPartition, DeleteRecordsPartitionResult]
      for (i <- 0 until responses.size()) {
        val topicPartition = partitionsInOrder(i)
        val advanceResponse = responses.get(i)
        if (advanceResponse.errors() == Errors.NONE &&
          advanceResponse.remoteLogStartOffset() != AdvanceCrossTierLogStartOffsetResponse.NO_OFFSET) {
          val stored = advanceResponse.remoteLogStartOffset()
          // Write-through so the leader's local read path does not re-query the control plane.
          sharedState.crossTierLogStartCache().put(
            new TopicIdPartition(requests.get(i).topicId(), topicPartition.partition, topicPartition.topic), stored)
          replacements += topicPartition -> new DeleteRecordsPartitionResult()
            .setPartitionIndex(topicPartition.partition)
            .setLowWatermark(stored)
            .setErrorCode(Errors.NONE.code)
        }
      }
      replacements.toMap
    } catch {
      case e: Exception =>
        // Catch only Exception, not Throwable: control-plane failures are ControlPlaneException (a
        // RuntimeException), but Errors (e.g. OutOfMemoryError) must propagate rather than fail open.
        // Reporting failure must not fail the delete (the data is already deleted); leave the per-leg
        // low watermark in place and let the RLM's own report reconcile the control plane later.
        error(s"Failed to advance cross-tier log start offset for ${partitionsInOrder.mkString(", ")}", e)
        Map.empty
    }
  }

  /**
   * Whether `topicPartition` is a consolidating diskless topic on this broker (covers both switched
   * partitions, which carry a seal, and born-diskless partitions, which do not). Used by the
   * [[org.apache.kafka.server.log.remote.storage.RemoteLogManager]] when
   * [[crossTierRemoteLogStartOffset]] is unavailable. A consolidating partition defers its become-leader
   * report and remote expiration instead of falling back to a broker-local or inferred value. Mirrors the
   * guard in [[crossTierRemoteLogStartOffset]] so the two agree.
   */
  def isConsolidatingDisklessPartition(topicPartition: TopicPartition): Boolean =
    inklessSharedState.isDefined && _inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic)

  /**
   * The raw cross-tier remote log start (`logs.remote_log_start_offset`) for a consolidating diskless
   * partition, present after the control plane initializes it; empty when it is unset (NULL), for
   * non-consolidating/non-inkless partitions, or when unresolved.
   *
   * This is the reclaim floor and become-leader report source for the
   * [[org.apache.kafka.server.log.remote.storage.RemoteLogManager]]. Unlike [[crossTierEarliestOffset]]
   * it deliberately does NOT fall back to `log_start_offset` (the WAL prune frontier): that frontier can
   * run ahead of the true remote start, so using it as the reclaim floor would delete still-live remote
   * segments, and reporting it back would lock the wrong value in via the forward-only control-plane
   * advance. Returning empty makes the RLM defer its become-leader report and remote expiration.
   *
   * Reads the dedicated control-plane accessor rather than the write-through
   * [[io.aiven.inkless.cache.CrossTierLogStartCache]], since that cache is also populated by
   * ListOffsets(EARLIEST) read-throughs and can therefore hold a COALESCE'd frontier value.
   */
  def crossTierRemoteLogStartOffset(topicPartition: TopicPartition): OptionalLong = {
    val sharedState = inklessSharedState.orNull
    if (sharedState == null || !_inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic)) {
      return OptionalLong.empty()
    }
    val topicId = _inklessMetadataView.getTopicId(topicPartition.topic)
    if (topicId == null || topicId.equals(Uuid.ZERO_UUID)) {
      return OptionalLong.empty()
    }
    val tidp = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    try {
      sharedState.controlPlane().getCrossTierLogStart(tidp)
    } catch {
      case e: Exception =>
        warn(s"Failed to resolve cross-tier remote log start for $topicPartition from the control plane", e)
        OptionalLong.empty()
    }
  }

  /**
   * Returns whether RLMM has a readable remote segment covering `offset`.
   * Empty if `RemoteLogManager` is unset, the partition is not registered, RLMM is not ready, the
   * query fails, or a covering segment is still transitional. Empty means the caller retries.
   * A list failure is logged at warn in `RemoteLogManager`; unregistered and not-ready are the
   * normal become-leader window.
   */
  def hasReadableRemoteLogCoverage(topicPartition: TopicPartition, offset: Long): Optional[java.lang.Boolean] = {
    remoteLogManager match {
      case Some(rlm) => rlm.hasReadableRemoteLogCoverage(topicPartition, offset)
      case None => Optional.empty()
    }
  }

  /**
   * Returns the remote-prefix unknown generation for `topicPartition`.
   * DisklessLeaderEndPoint captures this before the RLMM query so a later register or fetcher
   * removal can ignore the in-flight mark.
   */
  def consolidationRemotePrefixGeneration(topicPartition: TopicPartition): Long =
    consolidationMetrics.map(_.remotePrefixGeneration(topicPartition)).getOrElse(0L)

  /**
   * Records whether the last WAL-gap prefix check for this partition was inconclusive (RLMM not
   * ready, unregistered, list failed, or a covering segment still transitional). `generation` is
   * the value captured before that check; a mismatch means a later register or fetcher removal
   * already cleared the latch. Alert semantics: the `ConsolidationRemotePrefixUnknown` row in
   * `docs/inkless/DISKLESS_CONSOLIDATION.md`.
   */
  def markConsolidationRemotePrefixUnknown(topicPartition: TopicPartition, unknown: Boolean, generation: Long): Unit =
    consolidationMetrics.foreach(_.setRemotePrefixUnknown(topicPartition, unknown, generation))

  def recordConsolidationTierRebuildRequest(topicPartition: TopicPartition): Unit =
    consolidationMetrics.foreach(_.recordTierRebuildRequest(topicPartition))

  /**
   * The authoritative, broker-agnostic cross-tier earliest offset for a consolidating diskless
   * partition, as tracked by the control plane (`COALESCE(remote_log_start_offset, log_start_offset)`,
   * what `ListOffsets(EARLIEST)` returns); empty for non-consolidating/non-inkless partitions or when
   * unresolved. Preferred over the broker-local `UnifiedLog.logStartOffset`, which only moves forward
   * (monotonic) and can sit above the true cross-tier earliest once the earlier data lives only in the
   * remote tier: on a rebuilt switched leader it is pinned at the seal (`classicToDisklessStartOffset`),
   * so using it would over-reclaim and reject reads of the surviving prefix `[earliest, seal)`. A
   * born-diskless partition has no seal; there the equivalent hazard is the control-plane earliest
   * itself degrading to the WAL prune frontier when `remote_log_start_offset` is NULL, which the raw
   * [[crossTierRemoteLogStartOffset]] guards for the irreversible reclaim path. Reads the write-through
   * [[io.aiven.inkless.cache.CrossTierLogStartCache]] first, else queries the control plane and caches
   * the hit; a stale entry can only be too low (safe: under-reclaims/over-serves).
   */
  def crossTierEarliestOffset(topicPartition: TopicPartition): OptionalLong = {
    val sharedState = inklessSharedState.orNull
    if (sharedState == null || !_inklessMetadataView.isConsolidatingDisklessTopic(topicPartition.topic)) {
      return OptionalLong.empty()
    }
    val topicId = _inklessMetadataView.getTopicId(topicPartition.topic)
    if (topicId == null || topicId.equals(Uuid.ZERO_UUID)) {
      return OptionalLong.empty()
    }
    val tidp = new TopicIdPartition(topicId, topicPartition.partition, topicPartition.topic)
    val cached = sharedState.crossTierLogStartCache().get(tidp)
    if (cached != null) {
      return OptionalLong.of(cached)
    }
    try {
      val responses = sharedState.controlPlane().listOffsets(
        util.List.of(new CpListOffsetsRequest(tidp, CpListOffsetsRequest.EARLIEST_TIMESTAMP)))
      if (responses != null && !responses.isEmpty) {
        val response = responses.get(0)
        if (response.errors() == Errors.NONE && response.offset() >= 0) {
          sharedState.crossTierLogStartCache().put(tidp, response.offset())
          return OptionalLong.of(response.offset())
        }
      }
      OptionalLong.empty()
    } catch {
      case e: Exception =>
        warn(s"Failed to resolve cross-tier earliest offset for $topicPartition from the control plane", e)
        OptionalLong.empty()
    }
  }

  // If all the following conditions are true, we need to put a delayed produce request and wait for replication to complete
  //
  // 1. required acks = -1
  // 2. there is data to append
  // 3. at least one partition append was successful (fewer errors than partitions)
  private def delayedProduceRequestRequired(requiredAcks: Short,
                                            entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
                                            localProduceResults: Map[TopicIdPartition, LogAppendResult]): Boolean = {
    requiredAcks == -1 &&
    entriesPerPartition.nonEmpty &&
    localProduceResults.values.count(_.exception.isDefined) < entriesPerPartition.size
  }

  private def isValidRequiredAcks(requiredAcks: Short): Boolean = {
    requiredAcks == -1 || requiredAcks == 1 || requiredAcks == 0
  }

  /**
   * Append the messages to the local replica logs
   */
  private def appendToLocalLog(internalTopicsAllowed: Boolean,
                               origin: AppendOrigin,
                               entriesPerPartition: Map[TopicIdPartition, MemoryRecords],
                               requiredAcks: Short,
                               requestLocal: RequestLocal,
                               verificationGuards: Map[TopicPartition, VerificationGuard]):
  Map[TopicIdPartition, LogAppendResult] = {
    val traceEnabled = isTraceEnabled
    def processFailedRecord(topicIdPartition: TopicIdPartition, t: Throwable) = {
      val logStartOffset = onlinePartition(topicIdPartition.topicPartition()).map(_.logStartOffset).getOrElse(-1L)
      brokerTopicStats.topicStats(topicIdPartition.topic).failedProduceRequestRate.mark()
      brokerTopicStats.allTopicsStats.failedProduceRequestRate.mark()
      t match {
        case _: InvalidProducerEpochException =>
          info(s"Error processing append operation on partition $topicIdPartition", t)
        case _ =>
          error(s"Error processing append operation on partition $topicIdPartition", t)
      }

      logStartOffset
    }

    if (traceEnabled)
      trace(s"Append [$entriesPerPartition] to local log")

    entriesPerPartition.map { case (topicIdPartition, records) =>
      brokerTopicStats.topicStats(topicIdPartition.topic).totalProduceRequestRate.mark()
      brokerTopicStats.allTopicsStats.totalProduceRequestRate.mark()

      // reject appending to internal topics if it is not allowed
      if (Topic.isInternal(topicIdPartition.topic) && !internalTopicsAllowed) {
        (topicIdPartition, LogAppendResult(
          LogAppendInfo.UNKNOWN_LOG_APPEND_INFO,
          Some(new InvalidTopicException(s"Cannot append to internal topic ${topicIdPartition.topic}")),
          hasCustomErrorMessage = false))
      } else {
        try {
          val partition = getPartitionOrException(topicIdPartition)
          val info = partition.appendRecordsToLeader(records, origin, requiredAcks, requestLocal,
            verificationGuards.getOrElse(topicIdPartition.topicPartition(), VerificationGuard.SENTINEL))
          val numAppendedMessages = info.numMessages

          // update stats for successfully appended bytes and messages as bytesInRate and messageInRate
          brokerTopicStats.topicStats(topicIdPartition.topic).bytesInRate().mark(records.sizeInBytes)
          brokerTopicStats.allTopicsStats.bytesInRate(false).mark(records.sizeInBytes)
          brokerTopicStats.topicStats(topicIdPartition.topic).messagesInRate.mark(numAppendedMessages)
          brokerTopicStats.allTopicsStats.messagesInRate.mark(numAppendedMessages)

          if (traceEnabled)
            trace(s"${records.sizeInBytes} written to log $topicIdPartition beginning at offset " +
              s"${info.firstOffset} and ending at offset ${info.lastOffset}")

          (topicIdPartition, LogAppendResult(info, exception = None, hasCustomErrorMessage = false))

        } catch {
          // NOTE: Failed produce requests metric is not incremented for known exceptions
          // it is supposed to indicate un-expected failures of a broker in handling a produce request
          case e@ (_: UnknownTopicOrPartitionException |
                   _: NotLeaderOrFollowerException |
                   _: RecordTooLargeException |
                   _: RecordBatchTooLargeException |
                   _: CorruptRecordException |
                   _: KafkaStorageException |
                   _: UnknownTopicIdException) =>
            (topicIdPartition, LogAppendResult(LogAppendInfo.UNKNOWN_LOG_APPEND_INFO, Some(e), hasCustomErrorMessage = false))
          case rve: RecordValidationException =>
            val logStartOffset = processFailedRecord(topicIdPartition, rve.invalidException)
            val recordErrors = rve.recordErrors
            (topicIdPartition, LogAppendResult(LogAppendInfo.unknownLogAppendInfoWithAdditionalInfo(logStartOffset, recordErrors),
              Some(rve.invalidException), hasCustomErrorMessage = true))
          case t: Throwable =>
            val logStartOffset = processFailedRecord(topicIdPartition, t)
            (topicIdPartition, LogAppendResult(LogAppendInfo.unknownLogAppendInfoWithLogStartOffset(logStartOffset),
              Some(t), hasCustomErrorMessage = false))
        }
      }
    }
  }

  def fetchOffset(topics: Seq[ListOffsetsTopic],
                  duplicatePartitions: Set[TopicPartition],
                  isolationLevel: IsolationLevel,
                  replicaId: Int,
                  clientId: String,
                  correlationId: Int,
                  version: Short,
                  buildErrorResponse: (Errors, ListOffsetsPartition) => ListOffsetsPartitionResponse,
                  responseCallback: Consumer[util.Collection[ListOffsetsTopicResponse]],
                  timeoutMs: Int = 0): Unit = {
    val maybeFetchOffsetJob: Option[FetchOffsetHandler.Job] = inklessFetchOffsetHandler.map(_.createJob())
    val statusByPartition = mutable.Map[TopicPartition, ListOffsetsPartitionStatus]()

    val classicFetch: (TopicPartition, ListOffsetsPartition, Boolean) => ListOffsetsPartitionStatus =
      (tp, p, allowFromFollower) =>
        classicFetchOffset(tp, p, replicaId, isolationLevel, version,
          correlationId, clientId, buildErrorResponse, allowFromFollower = allowFromFollower)
    val classicLogStart: TopicPartition => Option[Long] = tp => logManager.getLog(tp).map(_.logStartOffset)
    val hasCompleteClassicPrefix: (TopicPartition, Long) => Boolean =
      (tp, classicToDisklessStartOffset) => logManager.getLog(tp).exists(_.highWatermark >= classicToDisklessStartOffset)
    // The remote search starts at the leader epoch of the log start. A tier-state rebuild clears the epoch cache
    // before it restores it, so until then the search reads nothing below the local log start. The truncation count
    // is read first, so a truncation that the reads below straddle changes it and the range stops being current.
    // A queued remote search keeps the log start it read. Retention or DeleteRecords that moves the log start drops
    // the epoch of that offset, and the search then reads nothing, so a new log start also ends the range.
    // A client lookup hides a match at or past the last fetchable offset of its isolation level, as in
    // Partition.fetchOffsetForTimestamp, so the range of a client request ends there. The bound is read before the
    // search, so it's at or below the one that the search applies.
    val isClientRequest = replicaId == ListOffsetsRequest.CONSUMER_REPLICA_ID
    def lastFetchableOffset(log: UnifiedLog): Long =
      if (!isClientRequest) log.logEndOffset
      else if (isolationLevel == IsolationLevel.READ_COMMITTED) log.lastStableOffset
      else log.highWatermark
    val classicSearchRange: TopicPartition => ClassicSearchRange = tp => logManager.getLog(tp) match {
      case Some(log) =>
        val truncationCount = log.truncationCount()
        val logStartOffset = log.logStartOffset
        val remotePrefixUnsearchable = log.remoteLogEnabled() && logStartOffset < log.localLogStartOffset &&
          log.leaderEpochCache.epochForOffset(logStartOffset).isEmpty
        val end = if (remotePrefixUnsearchable) logStartOffset else lastFetchableOffset(log)
        ClassicSearchRange(end, () => logManager.getLog(tp).exists(_ eq log) &&
          log.truncationCount() == truncationCount && log.logStartOffset == logStartOffset)
      case None => ClassicSearchRange.Unknown
    }

    topics.foreach { topic =>
      topic.partitions.asScala.foreach { partition =>
        val topicPartition = new TopicPartition(topic.name, partition.partitionIndex)
        if (duplicatePartitions.contains(topicPartition)) {
          debug(s"OffsetRequest with correlation id $correlationId from client $clientId on partition $topicPartition " +
            s"failed because the partition is duplicated in the request.")
          statusByPartition += topicPartition ->
            ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.INVALID_REQUEST, partition))).build()
        } else if (isListOffsetsTimestampUnsupported(partition.timestamp(), version)) {
          statusByPartition += topicPartition ->
            ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.UNSUPPORTED_VERSION, partition))).build()
        } else if (maybeFetchOffsetJob.exists(_.mustHandle(topic.name))) {
          statusByPartition += topicPartition ->
            disklessFetchOffsetRouter.route(maybeFetchOffsetJob.get, () => inklessFetchOffsetHandler.get.createJob(),
              topicPartition, partition, replicaId, version, classicLogStart, hasCompleteClassicPrefix, classicSearchRange,
              classicFetch)
        } else {
          statusByPartition += topicPartition -> classicFetch(topicPartition, partition, false)
        }
      }
    }

    maybeFetchOffsetJob.foreach(_.start())

    if (delayedRemoteListOffsetsRequired(statusByPartition)) {
      val delayMs: Long = if (timeoutMs > 0) timeoutMs else config.remoteLogManagerConfig.remoteListOffsetsRequestTimeoutMs()
      // create delayed remote list offsets operation
      val delayedRemoteListOffsets = new DelayedRemoteListOffsets(delayMs, version, statusByPartition.asJava, tp => getPartitionOrException(tp), _inklessMetadataView.isDisklessTopic, responseCallback)
      // create a list of (topic, partition) pairs to use as keys for this delayed remote list offsets operation
      val listOffsetsRequestKeys = statusByPartition.keys.map(new TopicPartitionOperationKey(_)).toList
      // try to complete the request immediately, otherwise put it into the purgatory
      delayedRemoteListOffsetsPurgatory.tryCompleteElseWatch(delayedRemoteListOffsets, listOffsetsRequestKeys.asJava)
    } else {
      // we can respond immediately
      val responseTopics = statusByPartition.groupBy(e => e._1.topic()).map {
        case (topic, status) =>
          new ListOffsetsTopicResponse().setName(topic).setPartitions(status.values.flatMap(s => Some(s.responseOpt.get())).toList.asJava)
      }.toList
      responseCallback.accept(responseTopics.asJava)
    }
  }

  private def classicFetchOffset(topicPartition: TopicPartition,
                                 partition: ListOffsetsPartition,
                                 replicaId: Int,
                                 isolationLevel: IsolationLevel,
                                 version: Short,
                                 correlationId: Int,
                                 clientId: String,
                                 buildErrorResponse: (Errors, ListOffsetsPartition) => ListOffsetsPartitionResponse,
                                 allowFromFollower: Boolean
                                ): ListOffsetsPartitionStatus = {
    try {
      val fetchOnlyFromLeader = replicaId != ListOffsetsRequest.DEBUGGING_REPLICA_ID && !allowFromFollower
      val isClientRequest = replicaId == ListOffsetsRequest.CONSUMER_REPLICA_ID
      val isolationLevelOpt = if (isClientRequest)
        Some(isolationLevel)
      else
        None

      val resultHolder = fetchOffsetForTimestamp(topicPartition,
        partition.timestamp,
        isolationLevelOpt,
        if (partition.currentLeaderEpoch == ListOffsetsResponse.UNKNOWN_EPOCH) Optional.empty() else Optional.of(partition.currentLeaderEpoch),
        fetchOnlyFromLeader)

      if (resultHolder.timestampAndOffsetOpt().isPresent) {
        // This case is for normal topic that does not have remote storage.
        val timestampAndOffsetOpt = resultHolder.timestampAndOffsetOpt.get
        var partitionResponse = buildErrorResponse(Errors.NONE, partition)
        if (resultHolder.lastFetchableOffset.isPresent &&
          timestampAndOffsetOpt.offset >= resultHolder.lastFetchableOffset.get) {
          resultHolder.maybeOffsetsError.map(e => throw e)
        } else {
          partitionResponse = new ListOffsetsPartitionResponse()
            .setPartitionIndex(partition.partitionIndex)
            .setErrorCode(Errors.NONE.code)
            .setTimestamp(timestampAndOffsetOpt.timestamp)
            .setOffset(timestampAndOffsetOpt.offset)
          if (timestampAndOffsetOpt.leaderEpoch.isPresent && version >= 4)
            partitionResponse.setLeaderEpoch(timestampAndOffsetOpt.leaderEpoch.get)
        }
        ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(partitionResponse)).build()
      } else if (resultHolder.timestampAndOffsetOpt.isEmpty && resultHolder.futureHolderOpt.isEmpty) {
        // This is an empty offset response scenario
        resultHolder.maybeOffsetsError.map(e => throw e)
        ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.NONE, partition))).build()
      } else if (resultHolder.timestampAndOffsetOpt.isEmpty && resultHolder.futureHolderOpt.isPresent) {
        // This case is for topic enabled with remote storage and we want to search the timestamp in
        // remote storage using async fashion.
        ListOffsetsPartitionStatus.builder()
          .futureHolderOpt(resultHolder.futureHolderOpt())
          .lastFetchableOffset(resultHolder.lastFetchableOffset)
          .maybeOffsetsError(resultHolder.maybeOffsetsError)
          .build()
      } else {
        throw new IllegalStateException(s"Unexpected result holder state $resultHolder")
      }
    } catch {
      // NOTE: These exceptions are special cases since these error messages are typically transient or the client
      // would have received a clear exception and there is no value in logging the entire stack trace for the same
      case e @ (_ : UnknownTopicOrPartitionException |
                _ : NotLeaderOrFollowerException |
                _ : UnknownLeaderEpochException |
                _ : FencedLeaderEpochException |
                _ : KafkaStorageException |
                _ : UnsupportedForMessageFormatException) =>
        debug(s"Offset request with correlation id $correlationId from client $clientId on " +
          s"partition $topicPartition failed due to ${e.getMessage}")
        ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.forException(e), partition))).build()
      // Only V5 and newer ListOffset calls should get OFFSET_NOT_AVAILABLE
      case e: OffsetNotAvailableException =>
        if (version >= 5) {
          ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.forException(e), partition))).build()
        } else {
          ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.LEADER_NOT_AVAILABLE, partition))).build()
        }
      case e: Throwable =>
        error("Error while responding to offset request", e)
        ListOffsetsPartitionStatus.builder().responseOpt(Optional.of(buildErrorResponse(Errors.forException(e), partition))).build()
    }
  }

  private def delayedRemoteListOffsetsRequired(responseByPartition: Map[TopicPartition, ListOffsetsPartitionStatus]): Boolean = {
    responseByPartition.values.exists(status => status.futureHolderOpt.isPresent)
  }

  def fetchOffsetForTimestamp(topicPartition: TopicPartition,
                              timestamp: Long,
                              isolationLevel: Option[IsolationLevel],
                              currentLeaderEpoch: Optional[Integer],
                              fetchOnlyFromLeader: Boolean): OffsetResultHolder = {
    val partition = getPartitionOrException(topicPartition)
    partition.fetchOffsetForTimestamp(timestamp, isolationLevel, currentLeaderEpoch, fetchOnlyFromLeader, remoteLogManager)
  }

  /**
   * Returns [[LogReadResult]] with error if a task for RemoteStorageFetchInfo could not be scheduled successfully
   * else returns [[None]].
   */
  private def processRemoteFetch(remoteFetchInfo: RemoteStorageFetchInfo,
                                 params: FetchParams,
                                 responseCallback: Seq[(TopicIdPartition, FetchPartitionData)] => Unit,
                                 logReadResults: Seq[(TopicIdPartition, LogReadResult)],
                                 fetchPartitionStatus: Seq[(TopicIdPartition, FetchPartitionStatus)]): Option[LogReadResult] = {
    val key = new TopicPartitionOperationKey(remoteFetchInfo.topicPartition.topic(), remoteFetchInfo.topicPartition.partition())
    val remoteFetchResult = new CompletableFuture[RemoteLogReadResult]
    var remoteFetchTask: Future[Void] = null
    try {
      remoteFetchTask = remoteLogManager.get.asyncRead(remoteFetchInfo, (result: RemoteLogReadResult) => {
        val tp = topicIdPartition(remoteFetchInfo.topicPartition)
        val fetchOffset = remoteFetchInfo.fetchInfo.fetchOffset
        val outcome = result.error.toScala match {
          case Some(e: LeaderEpochNotAvailableException) if isRetainedByLocalLog(tp, fetchOffset) =>
            recordPrefixDeferral(tp, fetchOffset, None)
            new RemoteLogReadResult(Optional.empty, Optional.of(new OffsetNotAvailableException(e.getMessage)))
          case _ => result
        }
        remoteFetchResult.complete(outcome)
        delayedRemoteFetchPurgatory.checkAndComplete(key)
      })
    } catch {
      case e: RejectedExecutionException =>
        // Return the error if any in scheduling the remote fetch task
        warn("Unable to fetch data from remote storage", e)
        return Some(createLogReadResult(e))
    }

    val remoteFetchMaxWaitMs = config.remoteLogManagerConfig.remoteFetchMaxWaitMs().toLong
    val remoteFetch = new DelayedRemoteFetch(remoteFetchTask, remoteFetchResult, remoteFetchInfo, remoteFetchMaxWaitMs,
      fetchPartitionStatus, params, logReadResults, this, responseCallback)
    delayedRemoteFetchPurgatory.tryCompleteElseWatch(remoteFetch, util.Collections.singletonList(key))
    None
  }

  private def buildPartitionToFetchPartitionData(logReadResults: Seq[(TopicIdPartition, LogReadResult)],
                                                 remoteFetchTopicPartition: TopicPartition,
                                                 error: LogReadResult): Seq[(TopicIdPartition, FetchPartitionData)] = {
    logReadResults.map { case (tp, result) =>
      val fetchPartitionData = {
        if (tp.topicPartition().equals(remoteFetchTopicPartition))
          error
        else
          result
      }.toFetchPartitionData(false)

      tp -> fetchPartitionData
    }
  }

  private def findDisklessBatchesThroughControlPlane(requests: Seq[FindBatchRequest], maxBytes: Int = Int.MaxValue): Option[util.List[FindBatchResponse]] = {
    inklessSharedState.map { sharedState =>
      sharedState.controlPlane().findBatches(requests.asJava, maxBytes, sharedState.config().maxBatchesPerPartitionToFind())
    }
  }

  /**
   * Best-effort batch-metadata lookup for callers that can tolerate a stale view.
   *
   * With the batch coordinate cache enabled (default) it consults only this broker's local cache,
   * which holds only data this broker produced.
   * It cannot see batches committed on other brokers, so a negative answer does not mean "no data
   * exists" -- only "none known locally".
   * Callers needing an authoritative answer must go to the control plane (see FindBatchesJob).
   * Only with the cache disabled does this query the control plane directly.
   */
  def findDisklessBatches(requests: Seq[FindBatchRequest]): Option[util.List[FindBatchResponse]] = {
    inklessSharedState.flatMap { sharedState =>
      if (!sharedState.isBatchCoordinateCacheEnabled) {
        findDisklessBatchesThroughControlPlane(requests)
      } else {
        Some(requests.map { request =>
          val logFragment = sharedState.batchCoordinateCache().get(request.topicIdPartition(), request.offset())
          if (logFragment == null) {
            // Local miss: report empty rather than fall back to PG.
            // A cross-broker partition always misses here, so the caller must have its own fallback.
            //
            // TODO: route by recency once a per-partition HWM reference exists.
            // A caught-up fetch expects nothing, so a miss is fine, but a lagging fetch has data to
            // catch up on and should go to PG instead of waiting out the timeout.
            FindBatchResponse.success(
              util.List.of(),
              FindBatchResponse.UNKNOWN_OFFSET,
              FindBatchResponse.UNKNOWN_OFFSET
            )
          } else {
            FindBatchResponse.success(
              logFragment.batches().stream().map[BatchInfo](batchCoordinate => batchCoordinate.batchInfo(request.topicIdPartition())).toList,
              logFragment.logStartOffset(),
              logFragment.highWaterMark()
            )
          }
        }.asJava)
      }
    }
  }

  /**
   * Serves the diskless leg of a fetch.
   *
   * `fetchInfos` order is load-bearing and must already be the caller's rotated order: find_batches spends
   * the shared fetch.max.bytes in request-array order, and the move-to-end rotations outside this class
   * (the consumer's SubscriptionState, the broker's fetch session, the fetcher threads' partitionStates)
   * are what make that order fair across rounds. See the find_batches_v2 header comment for the full
   * contract. This is the last hop that can preserve the order, so every producer of the Seq handed in
   * here has to preserve it too.
   *
   * A supplement passes `deferPrefixReads = false`: the merge drops its errors, so no consumer sees
   * the `OFFSET_NOT_AVAILABLE` that the mapping would count.
   */
  def fetchDisklessMessages(params: FetchParams,
                            fetchInfos: Seq[(TopicIdPartition, PartitionData)],
                            deferPrefixReads: Boolean): CompletableFuture[Seq[(TopicIdPartition, FetchPartitionData)]] = {
    inklessFetchHandler match {
      case Some(handler) =>
        // fetchInfos.toMap would be a HashMap above 4 entries, whose iteration order ignores insertion.
        val ordered = mutable.LinkedHashMap.from(fetchInfos).asJava
        handler.handle(params, ordered).thenApply { results =>
          results.asScala.toSeq.map {
            case (tp, data) =>
              val fetchOffset = ordered.get(tp).fetchOffset
              if (deferPrefixReads && data.error == Errors.OFFSET_OUT_OF_RANGE
                && shouldDeferPrefixRead(params.isFromConsumer, tp, fetchOffset, data.logStartOffset)) {
                recordPrefixDeferral(tp, fetchOffset, Some(data.logStartOffset))
                tp -> new FetchPartitionData(
                  Errors.OFFSET_NOT_AVAILABLE,
                  data.highWatermark,
                  data.logStartOffset,
                  data.records,
                  data.divergingEpoch,
                  data.lastStableOffset,
                  data.abortedTransactions,
                  data.preferredReadReplica,
                  data.isReassignmentFetch
                )
              } else {
                stampDisklessLeaderEpoch(tp.topicPartition, data.records)
                tp -> data
              }
          }
        }
      case None =>
        if (fetchInfos.nonEmpty)
          error(s"Received diskless fetch request for topics ${fetchInfos.map(_._1.topic()).distinct.mkString(", ")} but diskless fetch handler is not available. " +
            s"Replying an empty response.")
        CompletableFuture.completedFuture(Seq.empty)
    }
  }

  /**
   * Sets the diskless leader epoch on the batches that a switched partition serves from diskless
   * storage. Diskless produce writes every batch with leader epoch 0, which is also a classic leader
   * epoch, so a position with that epoch can't be validated: `OffsetsForLeaderEpoch` can't tell a
   * classic position from a diskless one. The consolidated local log carries the same epoch.
   * Each fetch reads the batches into its own buffer, so the change stays in this response.
   */
  private def stampDisklessLeaderEpoch(topicPartition: TopicPartition, records: Records): Unit = {
    val disklessLeaderEpoch = _inklessMetadataView.getDisklessLeaderEpoch(topicPartition)
    if (disklessLeaderEpoch != PartitionRegistration.NO_DISKLESS_LEADER_EPOCH) {
      records match {
        case concatenated: ConcatenatedRecords =>
          concatenated.batches().forEach(_.setPartitionLeaderEpoch(disklessLeaderEpoch))
        case memory: MemoryRecords =>
          memory.batches().forEach(_.setPartitionLeaderEpoch(disklessLeaderEpoch))
        case _ =>
      }
    }
  }

  /**
   * Checks whether an `OFFSET_OUT_OF_RANGE` from the diskless path comes from a replica that hasn't
   * rebuilt its tier state, so the consumer should retry instead of resetting.
   * True for a consumer fetch on a consolidating topic with
   * `crossTierEarliest <= fetchOffset < disklessStartOffset`; false otherwise.
   * An unknown `crossTierEarliest` defers too: it is unknown only until the consolidation fetcher or a
   * `ListOffsets` fills the cache.
   * Replica fetches keep the error, because only a consumer resets its position on it.
   */
  private def shouldDeferPrefixRead(isFromConsumer: Boolean,
                                    tp: TopicIdPartition,
                                    fetchOffset: Long,
                                    disklessStartOffset: Long): Boolean =
    // Doesn't read the local log: the rebuild can finish between routing and this answer.
    isFromConsumer && fetchOffset < disklessStartOffset && consolidationActiveFor(tp.topicPartition()) && {
      // Reads the cache only: a miss would query the control plane on the fetch thread.
      val earliest = inklessSharedState.flatMap(s => Option(s.crossTierLogStartCache().get(tp)))
      earliest.forall(fetchOffset >= _.longValue)
    }

  /**
   * Checks whether `offset` of a consolidating topic is at or above the log start offset of the local log.
   * A remote read finds no leader epoch for such an offset only while this replica can't read the tier yet,
   * for example after a rebuild cleared the epoch cache. An offset below the log start is deleted, so its
   * error stays.
   */
  private def isRetainedByLocalLog(tp: TopicIdPartition, offset: Long): Boolean =
    consolidationActiveFor(tp.topicPartition()) &&
      getPartitionOrError(tp.topicPartition()).toOption.flatMap(_.log).exists(offset >= _.logStartOffset)

  /** Counts a deferred fetch, and logs at most one line per [[ReplicaManager.PrefixDeferralLogGapMs]]. */
  private def recordPrefixDeferral(tp: TopicIdPartition, fetchOffset: Long, disklessStartOffset: Option[Long]): Unit = {
    consolidationDeferredPrefixFetchRate.mark()
    val now = time.milliseconds
    val lastMs = lastPrefixDeferralLogMs.get
    if ((lastMs == 0L || now - lastMs >= PrefixDeferralLogGapMs) && lastPrefixDeferralLogMs.compareAndSet(lastMs, now))
      info(s"Answering consumer fetches of $tp ${disklessStartOffset.fold("from remote storage")(o => s"below the diskless WAL start $o")} with " +
        s"${Errors.OFFSET_NOT_AVAILABLE} until this replica can read the prefix; fetch offset $fetchOffset")
  }

  /** Logs at most one line per [[ReplicaManager.PrefixDeferralLogGapMs]] for a classic epoch lookup that this replica defers. */
  private def recordClassicEpochLookupDeferral(tp: TopicPartition, requestedEpoch: Int, seal: Long): Unit = {
    val now = time.milliseconds
    val lastMs = lastEpochLookupDeferralLogMs.get
    if ((lastMs == 0L || now - lastMs >= PrefixDeferralLogGapMs) && lastEpochLookupDeferralLogMs.compareAndSet(lastMs, now))
      info(s"Answering OffsetsForLeaderEpoch of $tp for classic epoch $requestedEpoch with ${Errors.NOT_LEADER_OR_FOLLOWER} " +
        s"until this replica holds the classic prefix up to the seal $seal")
  }

  /**
   * Create new FetchParams by scaling the maxBytes by a percentage.
   */
  def fetchParamsWithNewMaxBytes(originalParams: FetchParams, percentage: Float): FetchParams = {
    new FetchParams(originalParams.replicaId, originalParams.replicaEpoch, originalParams.maxWaitMs, originalParams.minBytes,
      Math.max((originalParams.maxBytes * percentage).toInt, originalParams.maxBytes),
      originalParams.isolation, originalParams.clientMetadata, originalParams.shareFetchRequest)
  }

  private[server] def recordConsolidationSupplementIssued(): Unit = consolidationSupplementRate.mark()
  private[server] def recordConsolidationSupplementBytes(bytes: Long): Unit = consolidationSupplementBytesPerSec.mark(bytes)
  private[server] def recordConsolidationLocalBytes(bytes: Long): Unit = consolidationLocalBytesPerSec.mark(bytes)

  private[server] def successfulSupplementBytes(data: Map[TopicIdPartition, FetchPartitionData]): Long =
    data.values.filter(_.error == Errors.NONE).map(_.records.sizeInBytes.toLong).sum

  /**
   * Walks `records` once and returns the last complete batch, plus whether the complete batches
   * account for all of its bytes. The batch iterator drops a partial tail, so a mismatch means the
   * read ended inside a batch.
   */
  private def scanLocalRead(records: Records): (Option[RecordBatch], Boolean) = {
    var last: RecordBatch = null
    var completeBytes = 0L
    records.batches().forEach { b =>
      last = b
      completeBytes += b.sizeInBytes()
    }
    (Option(last), completeBytes == records.sizeInBytes)
  }

  /**
   * Builds the diskless supplement fetch requests for consolidating partitions. For each tracked
   * partition, computes the remaining byte budget (original maxBytes minus what the local read
   * already returned) and emits a PartitionData starting where the local read stops. Partitions
   * whose local read returned no complete batch, whose remaining budget is zero, whose local read
   * hasn't reached the local log end offset (the classic->diskless seal), or whose local read was
   * redirected elsewhere are dropped. The inline fetch path calls it only when the local reads
   * fall short of minBytes. DelayedFetch.onComplete calls it on every completion without checking
   * minBytes again.
   */
  private[server] def buildConsolidationSupplementFetchInfos(
      supplements: Map[TopicIdPartition, Long],
      fetchInfos: Seq[(TopicIdPartition, PartitionData)],
      logReadResultMap: util.Map[TopicIdPartition, LogReadResult]
  ): Seq[(TopicIdPartition, PartitionData)] = {
    // Walk fetchInfos, not supplements: fetchInfos carries the rotated order that fetchDisklessMessages
    // requires (see its javadoc), whereas `supplements` is a mutable.HashMap whose iteration order is
    // arbitrary and stable for a given partition set.
    fetchInfos.flatMap { case (tp, pd) =>
      supplements.get(tp).flatMap { logEndOffset =>
        val readResult = Option(logReadResultMap.get(tp))
        // A preferred read replica or a remote storage redirect means the local read did not serve this
        // partition. The consumer switches replicas or waits for the remote read, so appending diskless
        // records would put them after data it hasn't received.
        val localReadUnusable = readResult.exists(r => r.error != Errors.NONE ||
          r.preferredReadReplica.isPresent || r.info.delayedRemoteStorageFetch.isPresent)
        val alreadyRead = readResult.map(_.info.records.sizeInBytes).getOrElse(0)
        val remainingBytes = Math.max(pd.maxBytes - alreadyRead, 0)
        // The supplement continues the local read, so a read without a complete batch gets none. An
        // empty read can come from an earlier partition using up the request byte budget, while the
        // log still holds data at the fetch offset. Supplementing it would skip [fetchOffset, logEndOffset).
        // Otherwise start where the local read stops. Diskless has the full range so it can serve from
        // any offset. This avoids a gap when the local read stopped at a segment boundary.
        // Scan the local read only when the cheap checks leave a supplement possible: the read must be
        // usable, non-empty, and leave byte budget. For a file-backed read, each scan costs a channel
        // read per batch.
        val scan =
          if (!localReadUnusable && alreadyRead > 0 && remainingBytes > 0) readResult.map(r => scanLocalRead(r.info.records))
          else None
        // A byte-limited local read can end inside a batch. The batch iterator drops that tail, so the
        // start offset points at the partial batch's base offset while the merge still keeps its bytes.
        // A partial batch is only safe as the last bytes of a response, so skip the supplement.
        // Only supplement once the local log is exhausted: the local read must have reached the
        // local log end offset, which for a frozen consolidating log equals the classic->diskless
        // seal. If it stopped at an earlier segment boundary (supplementStartOffset < logEndOffset),
        // skip the supplement — the consumer re-fetches and walks the remaining local segments, as
        // it would for any classic multi-segment lag. Supplementing from below the seal would stitch
        // the local prefix directly onto the diskless range (which starts at the seal) and silently
        // drop the committed range [supplementStartOffset, seal).
        scan match {
          case Some((Some(lastBatch), true)) if lastBatch.nextOffset() >= logEndOffset =>
            Some(tp -> new PartitionData(tp.topicId(), lastBatch.nextOffset(), pd.logStartOffset, remainingBytes, pd.currentLeaderEpoch, pd.lastFetchedEpoch))
          case _ => None
        }
      }
    }
  }

  /**
   * Merges a diskless supplement into the local-log fetch result for a consolidating partition.
   * The supplement provides records beyond the local logEndOffset, and its HW/LSO supersede
   * the local values. Local records are materialized from FileRecords to MemoryRecords if needed
   * before being passed to ConcatenatedRecords.
   */
  private[server] def mergeConsolidationSupplement(
      tp: TopicIdPartition,
      localData: FetchPartitionData,
      supplementData: FetchPartitionData
  ): FetchPartitionData = {
    // Local-log reads return FileRecords (a memory-mapped segment slice), not MemoryRecords.
    // ConcatenatedRecords backs onto MemoryRecords, so materialize the local slice into a
    // heap buffer first. This is the standard idiom used by AbstractFetcherThread and the
    // coordinator loaders for the same FileRecords->MemoryRecords conversion.
    val localRecords = localData.records match {
      case mr: MemoryRecords => mr
      case fr: FileRecords =>
        val buffer = ByteBuffer.allocate(fr.sizeInBytes)
        fr.readInto(buffer, 0)
        MemoryRecords.readableRecords(buffer)
      case other =>
        error(s"Unexpected Records type from local log read for $tp: ${other.getClass.getName}. Returning local data only.")
        return localData
    }
    val mergedRecords = try {
      ConcatenatedRecords.concat(localRecords, supplementData.records)
    } catch {
      case e: IllegalArgumentException =>
        error(s"${e.getMessage} for $tp. Returning local data only.")
        return localData
    }
    // Pass through local abortedTransactions so READ_COMMITTED consumers keep abort markers for
    // the local portion. Warn if present: transactions spanning the consolidation boundary into
    // the diskless portion are not supported and those offsets will have no abort markers.
    if (localData.abortedTransactions.isPresent && !localData.abortedTransactions.get.isEmpty)
      warn(s"Consolidating diskless partition $tp has aborted transactions in the local log but diskless " +
        s"storage does not support transactions — abort markers beyond logEndOffset will be missing")
    // isReassignmentFetch is false: the supplement only fires for consumer fetches, never for follower/reassignment paths.
    new FetchPartitionData(
      localData.error,
      supplementData.highWatermark,
      Math.min(localData.logStartOffset, supplementData.logStartOffset),
      mergedRecords,
      supplementData.divergingEpoch,
      supplementData.lastStableOffset,
      localData.abortedTransactions,
      localData.preferredReadReplica,
      false
    )
  }

  /**
   * Fetch messages from a replica, and wait until enough data can be fetched and return;
   * the callback function will be triggered either when timeout or required fetch info is satisfied.
   * Consumers may fetch from any replica, but followers can only fetch from the leader.
   */
  def fetchMessages(params: FetchParams,
                    fetchInfos: Seq[(TopicIdPartition, PartitionData)],
                    quota: ReplicaQuota,
                    responseCallback: Seq[(TopicIdPartition, FetchPartitionData)] => Unit): Unit = {
    if (fetchInfos.isEmpty) {
      responseCallback(Seq.empty)
      return
    }

    val disklessFetchInfos = new mutable.ArrayBuffer[(TopicIdPartition, PartitionData)]()
    val classicFetchInfos = new mutable.ArrayBuffer[(TopicIdPartition, PartitionData)]()
    val immediateFetchResponses = new mutable.ArrayBuffer[(TopicIdPartition, FetchPartitionData)]()
    // Legacy fetch versions (<13) omit the topic ID, so the request keys this partition with
    // Uuid.ZERO_UUID. maybeBackfillDisklessTopicId resolves the real topic ID for the diskless
    // read below, but the fetch session was built from the original (zero-UUID) request key. Track
    // the substitution here so respond() can restore the client's original partition identity,
    // keeping the fetch session lookup (FetchSession.scala) able to find its request data.
    val disklessTopicIdOverrides = new mutable.HashMap[TopicIdPartition, TopicIdPartition]()
    // Consolidating partitions served from local log that may need a diskless supplement.
    // Maps tp -> logEndOffset (the offset where the diskless supplement should start).
    val consolidatingLocalFetchSupplements = new mutable.HashMap[TopicIdPartition, Long]()

    fetchInfos.foreach { fetchInfo =>
      val (tp, fetchPartitionData) = fetchInfo
      val isDiskless = _inklessMetadataView.isDisklessTopic(tp.topic)
      var partitionLookupFailed = false
      if (!isDiskless) {
        classicFetchInfos += fetchInfo
      } else {
        val classicToDisklessStartOffset = _inklessMetadataView.getClassicToDisklessStartOffset(tp.topicPartition())
        // partitions with switching in progress should always serve from local log
        var shouldReadFromUnifiedLog = classicToDisklessStartOffset == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING
        if (consolidationActiveFor(tp.topicPartition())) {
          getPartitionOrError(tp.topicPartition) match {
            case Right(partition) =>
              // Deref partition.log once: it is swapped on log recreation and dir change, so
              // separate derefs can mix offsets from two different logs. The offsets below are still
              // read one at a time, and the consolidation fetcher can append between them. Read the
              // high watermark before LEO so that skew can only fail the supplement gate below, never
              // pass it on a stale anchor.
              val localLog = partition.log
              val localHighWatermark = localLog.map(_.highWatermark).getOrElse(0L)
              val logEndOffset = localLog.map(_.logEndOffset).getOrElse(0L)
              val localLogStartOffset = localLog.map(_.localLogStartOffset).getOrElse(0L)
              // Where the local read stops. Consumers are bounded by the high watermark because an
              // AZ-local replica may have appended data which is not fetchable yet. Followers and
              // future replicas are bounded by LEO, since LOG_END isolation permits them to
              // replicate the uncommitted suffix. A read_committed consumer stops at the last stable
              // offset instead, which this does not model: diskless carries no transactional data and
              // the switch aborts undecided transactions, so no consolidating partition has an
              // LSO below its high watermark. Derive the bound from params.isolation if that changes.
              val localReadFrontier =
                if (params.isFromConsumer) localHighWatermark else logEndOffset
              // Two ranges must stay on the local read path even when they sit above the isolation
              // frontier, because diskless cannot answer them: [logStartOffset, localLogStartOffset)
              // lives only in the remote tier once ConsolidatedDisklessLogPruner has pruned the
              // diskless batches, and [0, classicToDisklessStartOffset) is the classic prefix the
              // control plane never held. Both switch sentinels are negative, so a partition that
              // never switched keeps the frontier at the isolation bound. Without a local log there
              // is nothing to read locally and diskless is authoritative for the whole range.
              val readableFrontier =
                if (localLog.isEmpty) 0L
                else Math.max(Math.max(localReadFrontier, localLogStartOffset), classicToDisklessStartOffset)
              // A follower's local logStartOffset stays frozen at the switch. DeleteRecords and
              // retention advance only the real leader's log start and the control-plane cross-tier
              // earliest, never a follower's. With managed replicas the metadata transformer routes
              // consumers to a hash-selected replica (usually a follower), which then serves the read
              // from that stale local log, so the consumer could read records below the authoritative
              // earliest. Reject those with OFFSET_OUT_OF_RANGE so the consumer resets via
              // ListOffsets(EARLIEST). This covers every consumer fetch, not just pre-KIP-392 ones: a
              // modern consumer is served from the follower too (allowReplica is true for it once the
              // transformer points it at that replica). The leader is skipped since its own local
              // logStartOffset already advanced. Best effort: the cache is only ever stale-low, so a
              // few deleted records may survive until it refreshes.
              val mayServeFromFollowerLocalLog =
                params.isFromConsumer && !partition.isLeader
              val crossTierEarliest =
                if (mayServeFromFollowerLocalLog) crossTierEarliestOffset(tp.topicPartition())
                else OptionalLong.empty()
              if (crossTierEarliest.isPresent && fetchPartitionData.fetchOffset < crossTierEarliest.getAsLong) {
                immediateFetchResponses += tp -> new FetchPartitionData(
                  Errors.OFFSET_OUT_OF_RANGE,
                  UnifiedLog.UNKNOWN_OFFSET,
                  UnifiedLog.UNKNOWN_OFFSET,
                  MemoryRecords.EMPTY,
                  Optional.empty(),
                  OptionalLong.empty(),
                  Optional.empty(),
                  OptionalInt.empty(),
                  false
                )
                partitionLookupFailed = true
              } else if (fetchPartitionData.fetchOffset < readableFrontier) {
                shouldReadFromUnifiedLog = true
                // Same population as isBelowSealAndAheadOfLocalLog: inside this branch only the seal
                // can have raised the frontier. Keep the two in step. Marked here, not in the
                // carve-out, since DelayedFetch re-reads on completion and would count twice.
                // Followers ask for their own LEO on a leader below the seal, so they are excluded.
                if (params.isFromConsumer && fetchPartitionData.fetchOffset >= logEndOffset)
                  disklessSwitchedPrefixMissingFetchRate.mark()
                // Only a consumer read that starts inside the local log, at or above the seal, and
                // reaches its end can take a supplement. Outside that window the anchor asks object
                // storage for classic offsets. Below the seal, readFromLog doesn't serve the local
                // prefix, so a supplement there would follow records the consumer never received.
                // A pending classic-to-diskless switch has no committed seal.
                if (inklessSharedState.isDefined &&
                  params.isFromConsumer &&
                  classicToDisklessStartOffset != PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING &&
                  fetchPartitionData.fetchOffset >= classicToDisklessStartOffset &&
                  fetchPartitionData.fetchOffset >= localLogStartOffset &&
                  fetchPartitionData.fetchOffset < logEndOffset &&
                  localReadFrontier >= logEndOffset)
                  consolidatingLocalFetchSupplements += (tp -> logEndOffset)
              } else if (!shouldReadFromUnifiedLog && fetchPartitionData.fetchOffset < logEndOffset) {
                // The local log holds this offset but cannot serve it, so this read goes to Inkless.
                // A switch-pending partition is excluded because it was already routed to the local
                // log above, and a follower cannot reach this branch: its frontier is LEO.
                consolidationHighWatermarkLagFetchRate.mark()
              }
              // else: the fetch is at or beyond the frontier and beyond the local log, so diskless
              // is authoritative
            case Left(error) =>
              warn(s"Error while fetching partition ${tp.topicPartition()} for consolidating diskless topic: $error. " +
                s"Returning error for the fetch request since we cannot determine if the partition has switched to diskless or not.")
              immediateFetchResponses +=
                tp ->
                  new FetchPartitionData(
                    error,
                    UnifiedLog.UNKNOWN_OFFSET,
                    UnifiedLog.UNKNOWN_OFFSET,
                    MemoryRecords.EMPTY,
                    Optional.empty(),
                    OptionalLong.empty(),
                    Optional.empty(),
                    OptionalInt.empty(),
                    false
                  )
              partitionLookupFailed = true
          }
        } else {
          shouldReadFromUnifiedLog = shouldReadFromUnifiedLog ||
            (classicToDisklessStartOffset >= 0 && fetchPartitionData.fetchOffset < classicToDisklessStartOffset)
        }

        if (!partitionLookupFailed) {
          val disklessSwitchCompleted = !shouldReadFromUnifiedLog && classicToDisklessStartOffset >= 0
          if (params.isFromFollower && disklessSwitchCompleted) {
            var fetchError = Errors.NONE
            var divergingEpoch = Optional.empty[FetchResponseData.EpochEndOffset]
            // A recovered follower for a switched partition may already be caught up to the
            // seal offset but still be outside ISR. Record the seal-offset fetch so the normal
            // ISR expansion path can observe that the follower is caught up without reading
            // diskless data into the local log.
            if (fetchPartitionData.fetchOffset >= classicToDisklessStartOffset) {
              getPartitionOrError(tp.topicPartition) match {
                case Right(partition) =>
                  try {
                    // Use the classic follower-read validation without returning any records.
                    // In phase 2, local retention can move the local log start of the leader past the seal.
                    // A leader that holds no local record from there on, such as an idle one, can't read at
                    // the seal. A follower that rebuilt its log up to that offset would get
                    // OFFSET_OUT_OF_RANGE on every fetch and never hand off to consolidation.
                    val validationOffset = partition.log
                      .map(log => math.max(classicToDisklessStartOffset, log.localLogStartOffset))
                      .getOrElse(classicToDisklessStartOffset)
                    val fetchAtSeal = new PartitionData(
                      fetchPartitionData.topicId,
                      validationOffset,
                      fetchPartitionData.logStartOffset,
                      0,
                      fetchPartitionData.currentLeaderEpoch,
                      fetchPartitionData.lastFetchedEpoch
                    )
                    val readInfo = partition.fetchRecords(
                      fetchParams = params,
                      fetchPartitionData = fetchAtSeal,
                      fetchTimeMs = time.milliseconds,
                      maxBytes = 0,
                      minOneMessage = false,
                      updateFetchState = true
                    )
                    divergingEpoch = readInfo.divergingEpoch
                  } catch {
                    case NonFatal(e) =>
                      fetchError = Errors.forException(e)
                      if (fetchError == Errors.UNKNOWN_SERVER_ERROR) {
                        error(s"Error validating at-seal fetch from " +
                          s"${FetchRequest.describeReplicaId(params.replicaId)} on partition $tp " +
                          s"at seal $classicToDisklessStartOffset", e)
                      }
                  }
                case Left(error) => fetchError = error
              }
            }
            // The partition has fully switched to diskless and the follower is asking for an offset at or beyond it.
            // Followers must never replicate diskless records into their local log.
            // Empty records and HW at the seal offset make the follower treat the local log as caught up.
            // ReplicaFetcherThread evicts once this replica is in ISR, or immediately if consolidating.
            // logStartOffset=0 is a no-op for the follower (maybeIncrementLogStartOffset only ever advances),
            // so classic local data stays in place and can still serve consumer reads.
            immediateFetchResponses += tp ->
              new FetchPartitionData(
                fetchError,
                if (fetchError == Errors.NONE) classicToDisklessStartOffset else UnifiedLog.UNKNOWN_OFFSET,
                if (fetchError == Errors.NONE) 0L else UnifiedLog.UNKNOWN_OFFSET,
                MemoryRecords.EMPTY,
                divergingEpoch,
                OptionalLong.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                false
              )
          } else {
            (shouldReadFromUnifiedLog, config.disklessManagedReplicasEnabled) match {
              // Either born-diskless or completely switched to diskless
              case (false, _) =>
                maybeBackfillDisklessTopicId(tp) match {
                  case Some(backfilledTp) =>
                    disklessFetchInfos += (backfilledTp -> fetchPartitionData)
                    if (!backfilledTp.topicId.equals(tp.topicId)) disklessTopicIdOverrides += (backfilledTp -> tp)
                  case None =>
                    error(s"Got null topic id from KRaft metadata for diskless topic ${tp.topic}")
                    immediateFetchResponses += tp -> new FetchPartitionData(
                      Errors.UNKNOWN_TOPIC_ID,
                      UnifiedLog.UNKNOWN_OFFSET,
                      UnifiedLog.UNKNOWN_OFFSET,
                      MemoryRecords.EMPTY,
                      Optional.empty(),
                      OptionalLong.empty(),
                      Optional.empty(),
                      OptionalInt.empty(),
                      false
                    )
                }
              // Local log has data, managed replicas enabled — serve from local log
              case (true, true) =>
                classicFetchInfos += fetchInfo
              // Cannot read from UnifiedLog on a diskless topic if diskless managed replicas are not enabled.
              case (true, false) =>
                warn(s"Fetch from replica ${params.replicaId} for diskless topic " +
                  s"${tp.topic} partition ${tp.partition} with fetch offset ${fetchPartitionData.fetchOffset} rejected: " +
                  s"local log has data but managed replicas are not enabled.")
                immediateFetchResponses += tp -> new FetchPartitionData(
                  Errors.INVALID_REQUEST,
                  UnifiedLog.UNKNOWN_OFFSET,
                  UnifiedLog.UNKNOWN_OFFSET,
                  MemoryRecords.EMPTY,
                  Optional.empty(),
                  OptionalLong.empty(),
                  Optional.empty(),
                  OptionalInt.empty(),
                  false
                )
            }
          }
        }
      }
    }

    def respond(response: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      // Restore the client's original partition identity (see disklessTopicIdOverrides above)
      // before handing the response back to the fetch session/request layer.
      val restored =
        if (disklessTopicIdOverrides.isEmpty) response
        else response.map { case (backfilledTp, data) =>
          disklessTopicIdOverrides.get(backfilledTp) match {
            case Some(originalTp) => originalTp -> data
            case None => backfilledTp -> data
          }
        }
      responseCallback(restored ++ immediateFetchResponses)
    }

    if (classicFetchInfos.isEmpty && disklessFetchInfos.isEmpty) {
      respond(Seq.empty)
      return
    }

    inklessSharedState match {
      case None =>
        if (disklessFetchInfos.nonEmpty || consolidatingLocalFetchSupplements.nonEmpty) {
          val disklessTopics = disklessFetchInfos.map(_._1.topic()).distinct
          val consolidatingTopics = consolidatingLocalFetchSupplements.keys.map(_.topic()).toSeq.distinct
          val allTopics = (disklessTopics ++ consolidatingTopics).distinct
          error(s"Received diskless fetch request for topics ${allTopics.mkString(", ")} but diskless storage system is not enabled. " +
            s"Replying an empty response.")
          respond(Seq.empty)
          return
        }
      case Some(_) =>
    }

    // Older fetch versions (<13) don't have topicId in the request -- backfill it for backward compatibility
    def maybeBackfillDisklessTopicId(topicIdPartition: TopicIdPartition): Option[TopicIdPartition] = {
      if (topicIdPartition.topicId().equals(Uuid.ZERO_UUID)) {
        _inklessMetadataView.getTopicId(topicIdPartition.topic()) match {
          case Uuid.ZERO_UUID => None
          case topicId => Some(new TopicIdPartition(topicId, topicIdPartition.topicPartition()))
        }
      } else {
        Some(topicIdPartition)
      }
    }

    if (params.isFromFollower && disklessFetchInfos.nonEmpty && !config.disklessManagedReplicasEnabled) {
      warn(s"Follower fetch from replica ${params.replicaId} for diskless topics " +
        s"${disklessFetchInfos.map(_._1.topic()).distinct.mkString(", ")} " +
        s"rejected: managed replicas are not enabled.")
      responseCallback(Seq.empty)
      return
    }

    // Override maxWaitMs and minBytes with lower-bound if there are diskless fetches. Otherwise, leave the consumer-provided values.
    val maxWaitMs = if (disklessFetchInfos.nonEmpty) Math.max(config.disklessFetchMaxWaitMs.toLong, params.maxWaitMs) else params.maxWaitMs
    val minBytes = if (disklessFetchInfos.nonEmpty) Math.max(config.disklessFetchMinBytes, params.minBytes) else params.minBytes

    def delayedResponse(classicFetchPartitionStatus: Seq[(TopicIdPartition, FetchPartitionStatus)]): Boolean = {
      val disklessFetchPartitionStatus = disklessFetchInfos.map {
        case (k, partitionData) =>
          k -> FetchPartitionStatus(new LogOffsetMetadata(partitionData.fetchOffset), partitionData)
      }
      // If there are diskless fetches, enforce a lower bound on maxWaitMs to ensure that we wait at least as long as the
      // configured remote fetch max wait time. This is to ensure that we give enough time for the diskless fetches to complete,
      // and do not overload the control plane with too many requests.
      val delayedFetch = new DelayedFetch(
        params = params,
        classicFetchPartitionStatus = classicFetchPartitionStatus,
        disklessFetchPartitionStatus = disklessFetchPartitionStatus,
        replicaManager = this,
        quota = quota,
        maxWaitMs = Some(maxWaitMs),
        minBytes = Some(minBytes),
        consolidatingSupplements = if (params.isFromFollower) Map.empty else consolidatingLocalFetchSupplements.toMap,
        responseCallback = respond,
      )

      // create a list of (topic, partition) pairs to use as keys for this delayed fetch operation
      val classicDelayedFetchKeys = classicFetchPartitionStatus.map { case (tp, _) => new TopicPartitionOperationKey(tp) }.toList
      val disklessDelayedFetchKeys = disklessFetchPartitionStatus.map { case (tp, _) => new TopicPartitionOperationKey(tp) }.toList

      // try to complete the request immediately, otherwise put it into the purgatory;
      // this is because while the delayed fetch operation is being created, new requests
      // may arrive and hence make this operation completable.
      delayedFetchPurgatory.tryCompleteElseWatch(delayedFetch, (classicDelayedFetchKeys ++ disklessDelayedFetchKeys).asJava)
    }

    if (classicFetchInfos.isEmpty) {
      delayedResponse(Seq.empty)
      return
    }

    val classicParams = fetchParamsWithNewMaxBytes(params, classicFetchInfos.size.toFloat / fetchInfos.size.toFloat)

    // check if this fetch request can be satisfied right away
    val logReadResults = readFromLog(classicParams, classicFetchInfos, quota, readFromPurgatory = false)
    var bytesReadable: Long = 0
    var errorReadingData = false

    // The 1st topic-partition that has to be read from remote storage
    var remoteFetchInfo: Optional[RemoteStorageFetchInfo] = Optional.empty()

    var hasDivergingEpoch = false
    var hasPreferredReadReplica = false
    val logReadResultMap = new util.HashMap[TopicIdPartition, LogReadResult]

    var consolidationLocalBytes = 0L
    logReadResults.foreach { case (topicIdPartition, logReadResult) =>
      brokerTopicStats.topicStats(topicIdPartition.topicPartition.topic).totalFetchRequestRate.mark()
      brokerTopicStats.allTopicsStats.totalFetchRequestRate.mark()
      if (logReadResult.error != Errors.NONE)
        errorReadingData = true
      if (!remoteFetchInfo.isPresent && logReadResult.info.delayedRemoteStorageFetch.isPresent) {
        remoteFetchInfo = logReadResult.info.delayedRemoteStorageFetch
      }
      if (logReadResult.divergingEpoch.isPresent)
        hasDivergingEpoch = true
      if (logReadResult.preferredReadReplica.isPresent)
        hasPreferredReadReplica = true
      bytesReadable = bytesReadable + logReadResult.info.records.sizeInBytes
      if (consolidatingLocalFetchSupplements.contains(topicIdPartition)) {
        consolidationLocalBytes += logReadResult.info.records.sizeInBytes
      }
      logReadResultMap.put(topicIdPartition, logReadResult)
    }
    // Record consolidation byte/rate metrics only on the paths that respond from this synchronous
    // read. The delayedResponse path discards this read and re-reads (and re-issues the supplement)
    // inside DelayedFetch, which records there; marking here as well would double-count
    // (DelayedFetch.scala).
    var consolidationSupplementIssued = false
    var consolidationSupplementBytes = 0L
    def recordConsolidationMetricsIfAny(): Unit = {
      if (consolidationLocalBytes > 0) consolidationLocalBytesPerSec.mark(consolidationLocalBytes)
      if (consolidationSupplementIssued) consolidationSupplementRate.mark()
      if (consolidationSupplementBytes > 0) consolidationSupplementBytesPerSec.mark(consolidationSupplementBytes)
    }

    // For consolidating partitions where local log was read, supplement with diskless data if minBytes not satisfied.
    // Only runs when there are no pure-diskless partitions in the request: if disklessFetchInfos is non-empty the
    // request will park in DelayedFetch regardless, where the supplement runs concurrently with the diskless fetch.
    // Running it here as well would block for disklessFetchMaxWaitMs and then discard the result.
    var consolidationSupplementData = Map.empty[TopicIdPartition, FetchPartitionData]
    if (consolidatingLocalFetchSupplements.nonEmpty &&
      disklessFetchInfos.isEmpty &&
      !params.isFromFollower && // safeguard: followers must not receive diskless records merged into local-log data
      params.maxWaitMs > 0 && // safeguard: non-blocking polls must not be held by a diskless round-trip
      !hasPreferredReadReplica &&
      bytesReadable < params.minBytes &&
      !errorReadingData) {
      val supplementFetchInfos = buildConsolidationSupplementFetchInfos(consolidatingLocalFetchSupplements, fetchInfos, logReadResultMap)

      if (supplementFetchInfos.nonEmpty) {
        consolidationSupplementIssued = true
        try {
          val supplementParams = fetchParamsWithNewMaxBytes(params, supplementFetchInfos.size.toFloat / fetchInfos.size.toFloat)
          // Future not cancelled on failure — diskless reads are idempotent and hold no resources.
          consolidationSupplementData = fetchDisklessMessages(supplementParams, supplementFetchInfos, deferPrefixReads = false)
            .get(Math.max(config.disklessFetchMaxWaitMs.toLong, params.maxWaitMs), TimeUnit.MILLISECONDS)
            .toMap
          val supplementBytes = successfulSupplementBytes(consolidationSupplementData)
          consolidationSupplementBytes = supplementBytes
          bytesReadable += supplementBytes
        } catch {
          case e: InterruptedException =>
            Thread.currentThread().interrupt()
            logger.warn("Interrupted while fetching diskless supplement for consolidating partitions, returning local data only", e)
          case e: java.util.concurrent.TimeoutException =>
            logger.warn("Timed out fetching diskless supplement for consolidating partitions, returning local data only", e)
          case e: Throwable =>
            logger.warn("Failed to fetch diskless supplement for consolidating partitions, returning local data only", e)
        }
      }
    }

    val fetchPartitionData = logReadResults.map { case (tp, result) =>
      val isReassignmentFetch = params.isFromFollower && isAddingReplica(tp.topicPartition, params.replicaId)
      val localData = result.toFetchPartitionData(isReassignmentFetch)
      val mergedData = consolidationSupplementData.get(tp) match {
        case Some(supplementData) if supplementData.error == Errors.NONE && supplementData.records.sizeInBytes > 0 =>
          try mergeConsolidationSupplement(tp, localData, supplementData)
          catch {
            case e: Exception =>
              logger.warn(s"Failed to merge diskless supplement for consolidating partition $tp, returning local data only", e)
              localData
          }
        case _ => localData
      }
      tp -> mergedData
    }

    // Respond immediately if no remote fetches are required and any of the below conditions is true
    //                        1) fetch request does not want to wait
    //                        2) fetch request does not require any data
    //                        3) has enough data to respond
    //                        4) some error happens while reading data
    //                        5) we found a diverging epoch
    //                        6) has a preferred read replica
    if (!remoteFetchInfo.isPresent && disklessFetchInfos.isEmpty && (params.maxWaitMs <= 0 || bytesReadable >= params.minBytes || errorReadingData ||
      hasDivergingEpoch || hasPreferredReadReplica)) {
      recordConsolidationMetricsIfAny()
      respond(fetchPartitionData)
    } else {
      // construct the fetch results from the read results
      val fetchPartitionStatus = new mutable.ArrayBuffer[(TopicIdPartition, FetchPartitionStatus)]
      classicFetchInfos.foreach { case (topicIdPartition, partitionData) =>
        Option(logReadResultMap.get(topicIdPartition)).foreach(logReadResult => {
          val logOffsetMetadata = logReadResult.info.fetchOffsetMetadata
          fetchPartitionStatus += (topicIdPartition -> FetchPartitionStatus(logOffsetMetadata, partitionData))
        })
      }

      if (remoteFetchInfo.isPresent) {
        // In case of remote fetches, synchronously wait for diskless records and then perform the remote fetch.
        // This is currently a workaround to avoid modifying the DelayedRemoteFetch in order to correctly process
        // diskless fetches.
        val disklessFetchResults = try {
          val disklessParams = fetchParamsWithNewMaxBytes(params, disklessFetchInfos.size.toFloat / fetchInfos.size.toFloat)
          val disklessResponsesFuture = fetchDisklessMessages(disklessParams, disklessFetchInfos, deferPrefixReads = true)

          val response = disklessResponsesFuture.get(maxWaitMs, TimeUnit.MILLISECONDS)
          response.map { case (tp, data) =>
            val exception: Optional[Throwable] = data.error match {
              case Errors.NONE => Optional.empty()
              case ex => Optional.of(ex.exception())
            }
            tp -> new LogReadResult(
              new FetchDataInfo(new LogOffsetMetadata(0L), data.records), // offset is ignored
              data.divergingEpoch, data.highWatermark, data.logStartOffset, data.highWatermark, data.logStartOffset,
              0L, // fetchTimeMs is ignored
              data.lastStableOffset, data.preferredReadReplica,
              exception
            )
          }
        } catch {
          case e: Throwable =>
            warn("Error while fetching diskless records for remote fetch, returning error for the remote fetch and " +
              "data read from local log segment for other topic-partitions if there are any", e)
            disklessFetchInfos.map { case (tp, _) =>
              tp -> new LogReadResult(
                FetchDataInfo.empty(-1L),
                Optional.empty(), -1L, -1L, -1L, -1L, 0L, OptionalLong.empty(), OptionalInt.empty(),
                Optional.of(e)
              )
            }
        }
        val readResults = logReadResults ++ disklessFetchResults
        recordConsolidationMetricsIfAny()
        val maybeLogReadResultWithError = processRemoteFetch(remoteFetchInfo.get(), classicParams, respond, readResults, fetchPartitionStatus)
        if (maybeLogReadResultWithError.isDefined) {
          // If there is an error in scheduling the remote fetch task, return what we currently have
          // (the data read from local log segment for the other topic-partitions) and an error for the topic-partition
          // that we couldn't read from remote storage
          val partitionToFetchPartitionData = buildPartitionToFetchPartitionData(readResults, remoteFetchInfo.get().topicPartition, maybeLogReadResultWithError.get)
          respond(partitionToFetchPartitionData)
        }
      } else {
        if (disklessFetchInfos.isEmpty && (bytesReadable >= params.minBytes || params.maxWaitMs <= 0)) {
          recordConsolidationMetricsIfAny()
          respond(fetchPartitionData)
        } else {
          delayedResponse(fetchPartitionStatus)
        }
      }
    }
  }

  /**
   * Returns true for a partition that has been switched from a classic topic to a diskless one
   * (`diskless.enable=true`) and whose `classicToDisklessStartOffset` has been sealed at a
   * non-negative offset. For these partitions every replica still can host the classic local/remote
   * log below the seal offset. Switch-pending (`-2`) and never-switched (`-1`) partitions are excluded.
   *
   * The `isDisklessTopic` check is also a guard against unnecessary metadata-image lookups in the
   * hot fetch path for the non-diskless case.
   */
  private[server] def isPartitionSwitchedFromClassicToDiskless(tp: TopicIdPartition): Boolean = {
    _inklessMetadataView.isDisklessTopic(tp.topic) &&
      _inklessMetadataView.getClassicToDisklessStartOffset(tp.topicPartition) >= 0L
  }

  /**
   * Returns true for a consolidating partition whose switch is not still pending.
   * ISR is not checked: born-diskless replicas join ISR before their local fetch state is ready.
   *
   * Pending partitions are excluded because they have no diskless leg to fall back on, so a replica
   * read there can answer OFFSET_OUT_OF_RANGE for records the leader holds.
   */
  private[server] def isManagedConsolidatingDisklessPartition(tp: TopicPartition): Boolean = {
    consolidationEnabledFor(tp.topic) &&
      _inklessMetadataView.getClassicToDisklessStartOffset(tp) !=
        PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING
  }

  /**
   * Returns true when a local read returned records of the classic prefix in phase 2 of the
   * classic-to-diskless switch.
   *
   * The controller adds every live replica to the ISR in phase 2 without checking its local copy of the
   * prefix, so only the remote copy is trusted. The check runs on what the read returned, not on the
   * log offsets before it: forced deletion advances the local log start offset before it removes the
   * segments, a log directory move can swap the log, and `DelayedFetch` reads without `fetchMessages`.
   * Tiered reads leave the local read through `OffsetOutOfRangeException`, so they never reach it.
   */
  private def servesLocalClassicPrefix(tp: TopicIdPartition, fetchOffset: Long, fetchedData: FetchDataInfo): Boolean =
    fetchedData.records.sizeInBytes > 0 && isClassicPrefixOffsetInRemoteStorage(tp, fetchOffset)

  private def isClassicPrefixOffsetInRemoteStorage(tp: TopicIdPartition, offset: Long): Boolean = {
    val seal = _inklessMetadataView.getClassicToDisklessStartOffset(tp.topicPartition)
    seal >= 0 && offset < seal && _inklessMetadataView.isClassicPrefixInRemoteStorage(tp.topicPartition)
  }

  /**
   * Returns true when a consumer read below the seal in phase 2 of the classic-to-diskless switch takes
   * the tiered path although the local log still holds the offset. Forced deletion can't remove a segment
   * that also holds records at or above the seal. A follower that started consolidating on a release that
   * didn't wait for phase 2 has one. The bound is the one forced deletion uses: a tiered read past it
   * fails with `OFFSET_OUT_OF_RANGE` and resets the consumer. `RemoteLogManager.read` takes the epoch from
   * the local leader epoch cache, so the offset must also sit below the log end offset.
   */
  private def readsLocalClassicPrefixFromRemoteStorage(tp: TopicIdPartition, params: FetchParams,
                                                       log: UnifiedLog, offset: Long): Boolean =
    params.isFromConsumer && remoteLogManager.isDefined && log.remoteLogEnabled() &&
      offset <= log.highestOffsetInRemoteStorage && offset < log.logEndOffset &&
      isClassicPrefixOffsetInRemoteStorage(tp, offset)

  /**
   * Returns true when this offset sits below the classic-to-diskless seal and beyond what this replica
   * has replicated: the leader holds it and this replica will, so the fetch waits rather than being
   * answered or refused. Used by both halves of that decision, the read and the purgatory.
   */
  private[server] def isBelowSealAndAheadOfLocalLog(tp: TopicPartition,
                                                    fetchOffset: Long,
                                                    localLogEndOffset: Long): Boolean =
    fetchOffset >= localLogEndOffset &&
      fetchOffset < _inklessMetadataView.getClassicToDisklessStartOffset(tp)

  /**
   * Returns true when a fetch carrying no `clientMetadata` may read this partition from a replica
   * that is not the partition leader, because the metadata transformer advertised that replica.
   *
   * `DelayedFetch` must reach the same answer: its offset snapshot also runs with `fetchOnlyLeader`,
   * and refusing there force-completes the parked request instead of waiting.
   */
  private[server] def allowsOlderConsumerReplicaRead(tp: TopicIdPartition, params: FetchParams): Boolean = {
    params.isFromConsumer && params.clientMetadata.isEmpty && !params.shareFetchRequest &&
      (isPartitionSwitchedFromClassicToDiskless(tp) ||
        isManagedConsolidatingDisklessPartition(tp.topicPartition))
  }

  /**
   * Read from multiple topic partitions at the given offset up to maxSize bytes
   */
  def readFromLog(
    params: FetchParams,
    readPartitionInfo: Seq[(TopicIdPartition, PartitionData)],
    quota: ReplicaQuota,
    readFromPurgatory: Boolean): Seq[(TopicIdPartition, LogReadResult)] = {
    val traceEnabled = isTraceEnabled

    def checkFetchDataInfo(partition: Partition, givenFetchedDataInfo: FetchDataInfo) = {
      if (params.isFromFollower && shouldLeaderThrottle(quota, partition, params.replicaId)) {
        // If the partition is being throttled, simply return an empty set.
        new FetchDataInfo(givenFetchedDataInfo.fetchOffsetMetadata, MemoryRecords.EMPTY)
      } else if (givenFetchedDataInfo.firstEntryIncomplete) {
        // Replace incomplete message sets with an empty one as consumers can make progress in such
        // cases and don't need to report a `RecordTooLargeException`
        new FetchDataInfo(givenFetchedDataInfo.fetchOffsetMetadata, MemoryRecords.EMPTY)
      } else {
        givenFetchedDataInfo
      }
    }

    def read(tp: TopicIdPartition, fetchInfo: PartitionData, limitBytes: Int, minOneMessage: Boolean): LogReadResult = {
      val offset = fetchInfo.fetchOffset
      val partitionFetchSize = fetchInfo.maxBytes
      val followerLogStartOffset = fetchInfo.logStartOffset

      val adjustedMaxBytes = math.min(fetchInfo.maxBytes, limitBytes)
      var log: UnifiedLog = null
      var partition : Partition = null
      val fetchTimeMs = time.milliseconds
      try {
        if (traceEnabled)
          trace(s"Fetching log segment for partition $tp, offset $offset, partition fetch size $partitionFetchSize, " +
            s"remaining response limit $limitBytes" +
            (if (minOneMessage) s", ignoring response/partition size limits" else ""))

        partition = getPartitionOrException(tp.topicPartition)

        // Check if topic ID from the fetch request/session matches the ID in the log
        val topicId = if (tp.topicId == Uuid.ZERO_UUID) None else Some(tp.topicId)
        if (!hasConsistentTopicId(topicId, partition.topicId))
          throw new InconsistentTopicIdException("Topic ID in the fetch session did not match the topic ID in the log.")

        // If we are the leader, determine the preferred read-replica
        val preferredReadReplica = params.clientMetadata.toScala.flatMap(
          metadata => findPreferredReadReplica(partition, metadata, params.replicaId, fetchInfo.fetchOffset, fetchTimeMs))

        if (preferredReadReplica.isDefined) {
          replicaSelectorPlugin.foreach { selector =>
            debug(s"Replica selector ${selector.get.getClass.getSimpleName} returned preferred replica " +
              s"${preferredReadReplica.get} for ${params.clientMetadata}")
          }
          // If a preferred read-replica is set, skip the read
          val offsetSnapshot = partition.fetchOffsetSnapshot(fetchInfo.currentLeaderEpoch, fetchOnlyFromLeader = false)
          new LogReadResult(new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY),
            Optional.empty(),
            offsetSnapshot.highWatermark.messageOffset,
            offsetSnapshot.logStartOffset,
            offsetSnapshot.logEndOffset.messageOffset,
            followerLogStartOffset,
            -1L,
            OptionalLong.of(offsetSnapshot.lastStableOffset.messageOffset),
            if (preferredReadReplica.isDefined) OptionalInt.of(preferredReadReplica.get) else OptionalInt.empty(),
            Optional.empty())
        } else {
          val allowReplica = !params.fetchOnlyLeader() || allowsOlderConsumerReplicaRead(tp, params)
          log = partition.localLogWithEpochOrThrow(fetchInfo.currentLeaderEpoch, !allowReplica)

          // Try the read first, this tells us whether we need all of adjustedFetchSize for this partition
          val readInfo: LogReadInfo = partition.fetchRecords(
            fetchParams = params,
            fetchPartitionData = fetchInfo,
            fetchTimeMs = fetchTimeMs,
            maxBytes = adjustedMaxBytes,
            minOneMessage = minOneMessage,
            updateFetchState = !readFromPurgatory,
            allowReplica = allowReplica)

          if (servesLocalClassicPrefix(tp, offset, readInfo.fetchedData)) {
            // A log directory move can promote a log that still holds the prefix, and nothing else
            // retries the deletion then.
            if (log.remoteLogEnabled() && !log.config.remoteLogCopyDisable &&
                deferredClassicPrefixDeletions.add(tp.topicPartition))
              stateChangeLogger.info(s"Queued the deletion of the local classic prefix of ${tp.topicPartition}: " +
                s"a read at offset $offset below the seal found local records. The highest offset in remote " +
                s"storage is ${log.highestOffsetInRemoteStorage}")
            if (readsLocalClassicPrefixFromRemoteStorage(tp, params, log, offset))
              throw new OffsetOutOfRangeException(s"Partition ${tp.topicPartition} serves offset $offset " +
                "below the seal from remote storage")
            throw new NotLeaderOrFollowerException(s"Partition ${tp.topicPartition} serves the classic " +
              s"prefix below the seal from remote storage only, and the local log still holds offset $offset")
          }

          val fetchDataInfo = checkFetchDataInfo(partition, readInfo.fetchedData)

          new LogReadResult(fetchDataInfo,
            readInfo.divergingEpoch,
            readInfo.highWatermark,
            readInfo.logStartOffset,
            readInfo.logEndOffset,
            followerLogStartOffset,
            fetchTimeMs,
            OptionalLong.of(readInfo.lastStableOffset),
            if (preferredReadReplica.isDefined) OptionalInt.of(preferredReadReplica.get) else OptionalInt.empty(),
            Optional.empty()
          )
        }
      } catch {
        // NOTE: Failed fetch requests metric is not incremented for known exceptions since it
        // is supposed to indicate un-expected failure of a broker in handling a fetch request
        case e@ (_: UnknownTopicOrPartitionException |
                 _: NotLeaderOrFollowerException |
                 _: UnknownLeaderEpochException |
                 _: FencedLeaderEpochException |
                 _: ReplicaNotAvailableException |
                 _: KafkaStorageException |
                 _: InconsistentTopicIdException) =>
          createLogReadResult(e)
        case e: OffsetOutOfRangeException =>
          handleOffsetOutOfRangeError(tp, params, fetchInfo, adjustedMaxBytes, minOneMessage, log, fetchTimeMs, e)
        case e: Throwable =>
          brokerTopicStats.topicStats(tp.topic).failedFetchRequestRate.mark()
          brokerTopicStats.allTopicsStats.failedFetchRequestRate.mark()

          val fetchSource = FetchRequest.describeReplicaId(params.replicaId)
          error(s"Error processing fetch with max size $adjustedMaxBytes from $fetchSource " +
            s"on partition $tp: $fetchInfo", e)

          new LogReadResult(new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY),
            Optional.empty(),
            UnifiedLog.UNKNOWN_OFFSET,
            UnifiedLog.UNKNOWN_OFFSET,
            UnifiedLog.UNKNOWN_OFFSET,
            UnifiedLog.UNKNOWN_OFFSET,
            -1L,
            OptionalLong.empty(),
            Optional.of(e)
          )
      }
    }

    var limitBytes = params.maxBytes
    val result = new mutable.ArrayBuffer[(TopicIdPartition, LogReadResult)]
    var minOneMessage = true
    readPartitionInfo.foreach { case (tp, fetchInfo) =>
      val readResult = read(tp, fetchInfo, limitBytes, minOneMessage)
      val recordBatchSize = readResult.info.records.sizeInBytes
      // Once we read from a non-empty partition, we stop ignoring request and partition level size limits
      if (recordBatchSize > 0)
        minOneMessage = false
      limitBytes = math.max(0, limitBytes - recordBatchSize)
      result += (tp -> readResult)
    }
    result
  }

  private def handleOffsetOutOfRangeError(tp: TopicIdPartition, params: FetchParams, fetchInfo: PartitionData,
                                          adjustedMaxBytes: Int, minOneMessage:
                                          Boolean, log: UnifiedLog, fetchTimeMs: Long,
                                          exception: OffsetOutOfRangeException): LogReadResult = {
    val offset = fetchInfo.fetchOffset
    // In case of offset out of range errors, handle it for tiered storage only if all the below conditions are true.
    //   1) remote log manager is enabled and it is available
    //   2) `log` instance should not be null here as that would have been caught earlier with NotLeaderOrFollowerException or ReplicaNotAvailableException.
    //   3) fetch offset is within the offset range of the remote storage layer
    if (remoteLogManager.isDefined && log != null && log.remoteLogEnabled() &&
      log.logStartOffset <= offset &&
      (offset < log.localLogStartOffset() || readsLocalClassicPrefixFromRemoteStorage(tp, params, log, offset)))
    {
      val highWatermark = log.highWatermark
      val leaderLogStartOffset = log.logStartOffset
      val leaderLogEndOffset = log.logEndOffset

      if (params.isFromFollower || params.isFromFuture) {
        // If it is from a follower or from a future replica, then send the offset metadata only as the data is already available in remote
        // storage and throw an error saying that this offset is moved to tiered storage.
        createLogReadResult(highWatermark, leaderLogStartOffset, leaderLogEndOffset,
          new OffsetMovedToTieredStorageException("Given offset" + offset + " is moved to tiered storage"))
      } else {
        val throttleTimeMs = remoteLogManager.get.getFetchThrottleTimeMs
        val fetchDataInfo = if (throttleTimeMs > 0) {
          // Record the throttle time for the remote log fetches
          remoteLogManager.get.fetchThrottleTimeSensor().record(throttleTimeMs, time.milliseconds())

          // We do not want to send an exception in a LogReadResult response (like we do in other cases when we send
          // UnknownOffsetMetadata), because it is classified as an error in reading the data, and a response is
          // immediately sent back to the client. Instead, we want to serve data for the other topic partitions of the
          // fetch request via delayed fetch if required (when sending immediate response, we skip delayed fetch).
          new FetchDataInfo(
            LogOffsetMetadata.UNKNOWN_OFFSET_METADATA,
            MemoryRecords.EMPTY,
            false,
            Optional.empty(),
            Optional.empty()
          )
        } else {
          val remoteStorageFetchInfoOpt = if (adjustedMaxBytes > 0) {
            // For consume fetch requests, create a dummy FetchDataInfo with the remote storage fetch information.
            // For the topic-partitions that need remote data, we will use this information to read the data in another thread.
            // After an unclean leader election before the switch, a remote segment can hold discarded
            // records past the seal. Those offsets belong to the diskless log, so the read ends at the seal.
            // The bound applies in both phases of the switch: in phase 1, a fetch below the local log
            // start offset also reads from remote storage.
            val seal = _inklessMetadataView.getClassicToDisklessStartOffset(tp.topicPartition)
            val upperBoundOffset = if (seal >= 0 && offset < seal) OptionalLong.of(seal) else OptionalLong.empty()
            Optional.of(new RemoteStorageFetchInfo(adjustedMaxBytes, minOneMessage, tp.topicPartition(), fetchInfo, params.isolation, upperBoundOffset))
          } else {
            Optional.empty[RemoteStorageFetchInfo]()
          }
          new FetchDataInfo(new LogOffsetMetadata(offset), MemoryRecords.EMPTY, false, Optional.empty(), remoteStorageFetchInfoOpt)
        }

        new LogReadResult(fetchDataInfo,
          Optional.empty(),
          highWatermark,
          leaderLogStartOffset,
          leaderLogEndOffset,
          fetchInfo.logStartOffset,
          fetchTimeMs,
          OptionalLong.of(log.lastStableOffset),
          Optional.empty[Throwable]())
      }
    } else if (params.isFromConsumer && log != null &&
      isBelowSealAndAheadOfLocalLog(tp.topicPartition, offset, log.logEndOffset)) {
      // The leader holds this offset and this replica will: the seal never exceeds the leader's log
      // end offset. Out of range would reset the consumer over a range missing only here, so answer
      // empty and let the fetch wait. DelayedFetch skips case F on the same condition.
      new LogReadResult(
        new FetchDataInfo(new LogOffsetMetadata(offset), MemoryRecords.EMPTY),
        Optional.empty(),
        log.highWatermark,
        log.logStartOffset,
        log.logEndOffset,
        fetchInfo.logStartOffset,
        fetchTimeMs,
        OptionalLong.of(log.lastStableOffset),
        Optional.empty[Throwable]())
    } else {
      createLogReadResult(exception)
    }
  }

  /**
    * Using the configured [[ReplicaSelector]], determine the preferred read replica for a partition given the
    * client metadata, the requested offset, and the current set of replicas. If the preferred read replica is the
    * leader, return None
    */
  def findPreferredReadReplica(partition: Partition,
                               clientMetadata: ClientMetadata,
                               replicaId: Int,
                               fetchOffset: Long,
                               currentTimeMs: Long): Option[Int] = {
    partition.leaderIdIfLocal.flatMap { leaderReplicaId =>
      // Don't look up preferred for follower fetches via normal replication
      if (FetchRequest.isValidBrokerId(replicaId))
        None
      else {
        replicaSelectorPlugin.flatMap { replicaSelector =>
          val replicaEndpoints = metadataCache.getPartitionReplicaEndpoints(partition.topicPartition,
            new ListenerName(clientMetadata.listenerName)).asScala
          val replicaInfoSet = mutable.Set[ReplicaView]()

          partition.remoteReplicas.foreach { replica =>
            val replicaState = replica.stateSnapshot
            // Exclude replicas that are not in the ISR as the follower may lag behind. Worst case, the follower
            // will continue to lag and the consumer will fall behind the produce. The leader will
            // continuously pick the lagging follower when the consumer refreshes its preferred read replica.
            // This can go on indefinitely.
            if (partition.inSyncReplicaIds.contains(replica.brokerId) &&
                replicaState.logEndOffset >= fetchOffset &&
                replicaState.logStartOffset <= fetchOffset) {

              replicaInfoSet.add(new DefaultReplicaView(
                replicaEndpoints.getOrElse(replica.brokerId, Node.noNode()),
                replicaState.logEndOffset,
                currentTimeMs - replicaState.lastCaughtUpTimeMs
              ))
            }
          }

          val leaderReplica = new DefaultReplicaView(
            replicaEndpoints.getOrElse(leaderReplicaId, Node.noNode()),
            partition.localLogOrException.logEndOffset,
            0L
          )
          replicaInfoSet.add(leaderReplica)

          val partitionInfo = new DefaultPartitionView(replicaInfoSet.asJava, leaderReplica)
          replicaSelector.get.select(partition.topicPartition, clientMetadata, partitionInfo).toScala.collect {
            // Even though the replica selector can return the leader, we don't want to send it out with the
            // FetchResponse, so we exclude it here
            case selected if !selected.endpoint.isEmpty && selected != leaderReplica => selected.endpoint.id
          }
        }
      }
    }
  }

  /**
   *  To avoid ISR thrashing, we only throttle a replica on the leader if it's in the throttled replica list,
   *  the quota is exceeded and the replica is not in sync.
   */
  def shouldLeaderThrottle(quota: ReplicaQuota, partition: Partition, replicaId: Int): Boolean = {
    val isReplicaInSync = partition.inSyncReplicaIds.contains(replicaId)
    !isReplicaInSync && quota.isThrottled(partition.topicPartition) && quota.isQuotaExceeded
  }

  def getLogConfig(topicPartition: TopicPartition): Option[LogConfig] = localLog(topicPartition).map(_.config)

  def becomeLeaderOrFollower(correlationId: Int,
                             leaderAndIsrRequest: LeaderAndIsrRequest,
                             onLeadershipChange: (Iterable[Partition], Iterable[Partition]) => Unit): LeaderAndIsrResponse = {
    val startMs = time.milliseconds()
    replicaStateChangeLock synchronized {
      val controllerId = leaderAndIsrRequest.controllerId
      val requestPartitionStates = leaderAndIsrRequest.partitionStates.asScala
      stateChangeLogger.info(s"Handling LeaderAndIsr request correlationId $correlationId from controller " +
        s"$controllerId for ${requestPartitionStates.size} partitions")
      if (stateChangeLogger.isTraceEnabled)
        requestPartitionStates.foreach { partitionState =>
          stateChangeLogger.trace(s"Received LeaderAndIsr request $partitionState " +
            s"correlation id $correlationId from controller $controllerId " +
            s"epoch ${leaderAndIsrRequest.controllerEpoch}")
        }
      val topicIds = leaderAndIsrRequest.topicIds()
      def topicIdFromRequest(topicName: String): Option[Uuid] = {
        val topicId = topicIds.get(topicName)
        // if invalid topic ID return None
        if (topicId == null || topicId == Uuid.ZERO_UUID)
          None
        else
          Some(topicId)
      }

      val response = {
        if (leaderAndIsrRequest.controllerEpoch < controllerEpoch) {
          stateChangeLogger.warn(s"Ignoring LeaderAndIsr request from controller $controllerId with " +
            s"correlation id $correlationId since its controller epoch ${leaderAndIsrRequest.controllerEpoch} is old. " +
            s"Latest known controller epoch is $controllerEpoch")
          leaderAndIsrRequest.getErrorResponse(Errors.STALE_CONTROLLER_EPOCH.exception)
        } else {
          val responseMap = new mutable.HashMap[TopicPartition, Errors]
          controllerEpoch = leaderAndIsrRequest.controllerEpoch

          val partitions = new mutable.HashSet[Partition]()
          val partitionsToBeLeader = new mutable.HashMap[Partition, LeaderAndIsrRequest.PartitionState]()
          val partitionsToBeFollower = new mutable.HashMap[Partition, LeaderAndIsrRequest.PartitionState]()
          val topicIdUpdateFollowerPartitions = new mutable.HashSet[Partition]()
          val allTopicPartitionsInRequest = new mutable.HashSet[TopicPartition]()

          // First create the partition if it doesn't exist already
          requestPartitionStates.foreach { partitionState =>
            val topicPartition = new TopicPartition(partitionState.topicName, partitionState.partitionIndex)
            allTopicPartitionsInRequest += topicPartition
            val partitionOpt = getPartition(topicPartition) match {
              case HostedPartition.Offline(_) =>
                stateChangeLogger.warn(s"Ignoring LeaderAndIsr request from " +
                  s"controller $controllerId with correlation id $correlationId " +
                  s"epoch $controllerEpoch for partition $topicPartition as the local replica for the " +
                  "partition is in an offline log directory")
                responseMap.put(topicPartition, Errors.KAFKA_STORAGE_ERROR)
                None

              case HostedPartition.Online(partition) =>
                Some(partition)

              case HostedPartition.None =>
                val partition = Partition(topicPartition, time, this)
                allPartitions.putIfAbsent(topicPartition, HostedPartition.Online(partition))
                Some(partition)
            }

            // Next check the topic ID and the partition's leader epoch
            partitionOpt.foreach { partition =>
              val currentLeaderEpoch = partition.getLeaderEpoch
              val requestLeaderEpoch = partitionState.leaderEpoch
              val requestTopicId = topicIdFromRequest(topicPartition.topic)
              val logTopicId = partition.topicId

              if (!hasConsistentTopicId(requestTopicId, logTopicId)) {
                stateChangeLogger.error(s"Topic ID in memory: ${logTopicId.get} does not" +
                  s" match the topic ID for partition $topicPartition received: " +
                  s"${requestTopicId.get}.")
                responseMap.put(topicPartition, Errors.INCONSISTENT_TOPIC_ID)
              } else if (requestLeaderEpoch >= currentLeaderEpoch) {
                // If the leader epoch is valid record the epoch of the controller that made the leadership decision.
                // This is useful while updating the isr to maintain the decision maker controller's epoch in the zookeeper path
                if (partitionState.replicas.contains(localBrokerId)) {
                  partitions += partition
                  if (partitionState.leader == localBrokerId) {
                    partitionsToBeLeader.put(partition, partitionState)
                  } else {
                    partitionsToBeFollower.put(partition, partitionState)
                  }
                } else {
                  stateChangeLogger.warn(s"Ignoring LeaderAndIsr request from controller $controllerId with " +
                    s"correlation id $correlationId epoch $controllerEpoch for partition $topicPartition as itself is not " +
                    s"in assigned replica list ${partitionState.replicas.asScala.mkString(",")}")
                  responseMap.put(topicPartition, Errors.UNKNOWN_TOPIC_OR_PARTITION)
                }
              } else if (requestLeaderEpoch < currentLeaderEpoch) {
                stateChangeLogger.warn(s"Ignoring LeaderAndIsr request from " +
                  s"controller $controllerId with correlation id $correlationId " +
                  s"epoch $controllerEpoch for partition $topicPartition since its associated " +
                  s"leader epoch $requestLeaderEpoch is smaller than the current " +
                  s"leader epoch $currentLeaderEpoch")
                responseMap.put(topicPartition, Errors.STALE_CONTROLLER_EPOCH)
              } else {
                val error = requestTopicId match {
                  case Some(topicId) if logTopicId.isEmpty =>
                    // The controller may send LeaderAndIsr to upgrade to using topic IDs without bumping the epoch.
                    // If we have a matching epoch, we expect the log to be defined.
                    val log = localLogOrException(partition.topicPartition)
                    log.assignTopicId(topicId)
                    stateChangeLogger.info(s"Updating log for $topicPartition to assign topic ID " +
                      s"$topicId from LeaderAndIsr request from controller $controllerId with correlation " +
                      s"id $correlationId epoch $controllerEpoch")
                    if (partitionState.leader != localBrokerId)
                      topicIdUpdateFollowerPartitions.add(partition)
                    Errors.NONE
                  case None if logTopicId.isDefined && partitionState.leader != localBrokerId =>
                    // If we have a topic ID in the log but not in the request, we must have previously had topic IDs but
                    // are now downgrading. If we are a follower, remove the topic ID from the PartitionFetchState.
                    stateChangeLogger.info(s"Updating PartitionFetchState for $topicPartition to remove log topic ID " +
                      s"${logTopicId.get} since LeaderAndIsr request from controller $controllerId with correlation " +
                      s"id $correlationId epoch $controllerEpoch did not contain a topic ID")
                    topicIdUpdateFollowerPartitions.add(partition)
                    Errors.NONE
                  case _ =>
                    stateChangeLogger.info(s"Ignoring LeaderAndIsr request from " +
                      s"controller $controllerId with correlation id $correlationId " +
                      s"epoch $controllerEpoch for partition $topicPartition since its associated " +
                      s"leader epoch $requestLeaderEpoch matches the current leader epoch")
                    Errors.STALE_CONTROLLER_EPOCH
                }
                responseMap.put(topicPartition, error)
              }
            }
          }

          val highWatermarkCheckpoints = new LazyOffsetCheckpoints(this.highWatermarkCheckpoints.asJava)
          val partitionsBecomeLeader = if (partitionsToBeLeader.nonEmpty)
            makeLeaders(controllerId, controllerEpoch, partitionsToBeLeader, correlationId, responseMap,
              highWatermarkCheckpoints, topicIdFromRequest)
          else
            Set.empty[Partition]
          val partitionsBecomeFollower = if (partitionsToBeFollower.nonEmpty)
            makeFollowers(controllerId, controllerEpoch, partitionsToBeFollower, correlationId, responseMap,
              highWatermarkCheckpoints, topicIdFromRequest)
          else
            Set.empty[Partition]

          val followerTopicSet = partitionsBecomeFollower.map(_.topic).toSet
          updateLeaderAndFollowerMetrics(followerTopicSet)

          if (topicIdUpdateFollowerPartitions.nonEmpty)
            updateTopicIdForFollowers(controllerId, controllerEpoch, topicIdUpdateFollowerPartitions, correlationId, topicIdFromRequest)

          // We initialize highwatermark thread after the first LeaderAndIsr request. This ensures that all the partitions
          // have been completely populated before starting the checkpointing there by avoiding weird race conditions
          startHighWatermarkCheckPointThread()

          maybeAddLogDirFetchers(partitions, highWatermarkCheckpoints, topicIdFromRequest)

          replicaFetcherManager.shutdownIdleFetcherThreads()
          replicaAlterLogDirsManager.shutdownIdleFetcherThreads()

          remoteLogManager.foreach(rlm => rlm.onLeadershipChange((partitionsBecomeLeader.toSet: Set[TopicPartitionLog]).asJava, (partitionsBecomeFollower.toSet: Set[TopicPartitionLog]).asJava, topicIds))

          onLeadershipChange(partitionsBecomeLeader, partitionsBecomeFollower)

          val topics = new util.LinkedHashMap[Uuid, util.List[LeaderAndIsrResponse.PartitionError]]
          responseMap.foreachEntry { (tp, error) =>
            val topicId = topicIds.get(tp.topic)
            var partitionErrors = topics.get(topicId)
            if (partitionErrors == null) {
              partitionErrors = new util.ArrayList[LeaderAndIsrResponse.PartitionError]()
              topics.put(topicId, partitionErrors)
            }
            partitionErrors.add(new LeaderAndIsrResponse.PartitionError(tp.partition(), error.code))
          }
          new LeaderAndIsrResponse(Errors.NONE, topics)
        }
      }
      val endMs = time.milliseconds()
      val elapsedMs = endMs - startMs
      stateChangeLogger.info(s"Finished LeaderAndIsr request in ${elapsedMs}ms correlationId $correlationId from controller " +
        s"$controllerId for ${requestPartitionStates.size} partitions")
      response
    }
  }

  /**
   * Checks if the topic ID provided in the request is consistent with the topic ID in the log.
   * When using this method to handle a Fetch request, the topic ID may have been provided by an earlier request.
   *
   * If the request had an invalid topic ID (null or zero), then we assume that topic IDs are not supported.
   * The topic ID was not inconsistent, so return true.
   * If the log does not exist or the topic ID is not yet set, logTopicIdOpt will be None.
   * In both cases, the ID is not inconsistent so return true.
   *
   * @param requestTopicIdOpt the topic ID from the request if it exists
   * @param logTopicIdOpt the topic ID in the log if the log and the topic ID exist
   * @return true if the request topic id is consistent, false otherwise
   */
  private def hasConsistentTopicId(requestTopicIdOpt: Option[Uuid], logTopicIdOpt: Option[Uuid]): Boolean = {
    requestTopicIdOpt match {
      case None => true
      case Some(requestTopicId) => logTopicIdOpt.isEmpty || logTopicIdOpt.contains(requestTopicId)
    }
  }

  /**
   * KAFKA-8392
   * For topic partitions of which the broker is no longer a leader, delete metrics related to
   * those topics. Note that this means the broker stops being either a replica or a leader of
   * partitions of said topics
   */
  private def updateLeaderAndFollowerMetrics(newFollowerTopics: Set[String]): Unit = {
    val leaderTopicSet = leaderPartitionsIterator.map(_.topic).toSet
    newFollowerTopics.diff(leaderTopicSet).foreach(brokerTopicStats.removeOldLeaderMetrics)

    // remove metrics for brokers which are not followers of a topic
    leaderTopicSet.diff(newFollowerTopics).foreach(brokerTopicStats.removeOldFollowerMetrics)
  }

  protected[server] def maybeAddLogDirFetchers(partitions: Set[Partition],
                                               offsetCheckpoints: OffsetCheckpoints,
                                               topicIds: String => Option[Uuid]): Unit = {
    val futureReplicasAndInitialOffset = new mutable.HashMap[TopicPartition, InitialFetchState]
    for (partition <- partitions) {
      val topicPartition = partition.topicPartition
      logManager.getLog(topicPartition, isFuture = true).foreach { futureLog =>
        partition.log.foreach { _ =>
          val leader = new BrokerEndPoint(config.brokerId, "localhost", -1)

          // Add future replica log to partition's map if it's not existed
          if (partition.maybeCreateFutureReplica(futureLog.parentDir, offsetCheckpoints, topicIds(partition.topic))) {
            // pause cleaning for partitions that are being moved and start ReplicaAlterDirThread to move
            // replica from source dir to destination dir
            logManager.abortAndPauseCleaning(topicPartition)
          }

          futureReplicasAndInitialOffset.put(topicPartition, InitialFetchState(topicIds(topicPartition.topic), leader,
            partition.getLeaderEpoch, futureLog.highWatermark))
        }
      }
    }

    if (futureReplicasAndInitialOffset.nonEmpty) {
      // Even though it's possible that there is another thread adding fetcher for this future log partition,
      // but it's fine because `BrokerIdAndFetcherId` will be identical and the operation will be no-op.
      replicaAlterLogDirsManager.addFetcherForPartitions(futureReplicasAndInitialOffset)
    }
  }

  /*
   * Make the current broker to become leader for a given set of partitions by:
   *
   * 1. Stop fetchers for these partitions
   * 2. Update the partition metadata in cache
   * 3. Add these partitions to the leader partitions set
   *
   * If an unexpected error is thrown in this function, it will be propagated to KafkaApis where
   * the error message will be set on each partition since we do not know which partition caused it. Otherwise,
   * return the set of partitions that are made leader due to this method
   *
   *  TODO: the above may need to be fixed later
   */
  private def makeLeaders(controllerId: Int,
                          controllerEpoch: Int,
                          partitionStates: Map[Partition, LeaderAndIsrRequest.PartitionState],
                          correlationId: Int,
                          responseMap: mutable.Map[TopicPartition, Errors],
                          highWatermarkCheckpoints: OffsetCheckpoints,
                          topicIds: String => Option[Uuid]): Set[Partition] = {
    val traceEnabled = stateChangeLogger.isTraceEnabled
    partitionStates.keys.foreach { partition =>
      if (traceEnabled)
        stateChangeLogger.trace(s"Handling LeaderAndIsr request correlationId $correlationId from " +
          s"controller $controllerId epoch $controllerEpoch starting the become-leader transition for " +
          s"partition ${partition.topicPartition}")
      responseMap.put(partition.topicPartition, Errors.NONE)
    }

    val partitionsToMakeLeaders = mutable.Set[Partition]()

    try {
      // First stop fetchers for all the partitions
      replicaFetcherManager.removeFetcherForPartitions(partitionStates.keySet.map(_.topicPartition))
      stateChangeLogger.info(s"Stopped fetchers as part of LeaderAndIsr request correlationId $correlationId from " +
        s"controller $controllerId epoch $controllerEpoch as part of the become-leader transition for " +
        s"${partitionStates.size} partitions")
      // Update the partition information to be the leader
      partitionStates.foreachEntry { (partition, partitionState) =>
        try {
          if (partition.makeLeader(partitionState, highWatermarkCheckpoints, topicIds(partitionState.topicName))) {
            partitionsToMakeLeaders += partition
          }
        } catch {
          case e: KafkaStorageException =>
            stateChangeLogger.error(s"Skipped the become-leader state change with " +
              s"correlation id $correlationId from controller $controllerId epoch $controllerEpoch for partition ${partition.topicPartition} " +
              s"(last update controller epoch ${partitionState.controllerEpoch}) since " +
              s"the replica for the partition is offline due to storage error $e")
            // If there is an offline log directory, a Partition object may have been created and have been added
            // to `ReplicaManager.allPartitions` before `createLogIfNotExists()` failed to create local replica due
            // to KafkaStorageException. In this case `ReplicaManager.allPartitions` will map this topic-partition
            // to an empty Partition object. We need to map this topic-partition to OfflinePartition instead.
            markPartitionOffline(partition.topicPartition)
            responseMap.put(partition.topicPartition, Errors.KAFKA_STORAGE_ERROR)
        }
      }

    } catch {
      case e: Throwable =>
        partitionStates.keys.foreach { partition =>
          stateChangeLogger.error(s"Error while processing LeaderAndIsr request correlationId $correlationId received " +
            s"from controller $controllerId epoch $controllerEpoch for partition ${partition.topicPartition}", e)
        }
        // Re-throw the exception for it to be caught in KafkaApis
        throw e
    }

    if (traceEnabled)
      partitionStates.keys.foreach { partition =>
        stateChangeLogger.trace(s"Completed LeaderAndIsr request correlationId $correlationId from controller $controllerId " +
          s"epoch $controllerEpoch for the become-leader transition for partition ${partition.topicPartition}")
      }

    partitionsToMakeLeaders
  }

  /*
   * Make the current broker to become follower for a given set of partitions by:
   *
   * 1. Remove these partitions from the leader partitions set.
   * 2. Mark the replicas as followers so that no more data can be added from the producer clients.
   * 3. Stop fetchers for these partitions so that no more data can be added by the replica fetcher threads.
   * 4. Truncate the log and checkpoint offsets for these partitions.
   * 5. Clear the produce and fetch requests in the purgatory
   * 6. If the broker is not shutting down, add the fetcher to the new leaders.
   *
   * The ordering of doing these steps make sure that the replicas in transition will not
   * take any more messages before checkpointing offsets so that all messages before the checkpoint
   * are guaranteed to be flushed to disks
   *
   * If an unexpected error is thrown in this function, it will be propagated to KafkaApis where
   * the error message will be set on each partition since we do not know which partition caused it. Otherwise,
   * return the set of partitions that are made follower due to this method
   */
  private def makeFollowers(controllerId: Int,
                            controllerEpoch: Int,
                            partitionStates: Map[Partition, LeaderAndIsrRequest.PartitionState],
                            correlationId: Int,
                            responseMap: mutable.Map[TopicPartition, Errors],
                            highWatermarkCheckpoints: OffsetCheckpoints,
                            topicIds: String => Option[Uuid]) : Set[Partition] = {
    val traceLoggingEnabled = stateChangeLogger.isTraceEnabled
    partitionStates.foreachEntry { (partition, partitionState) =>
      if (traceLoggingEnabled)
        stateChangeLogger.trace(s"Handling LeaderAndIsr request correlationId $correlationId from controller $controllerId " +
          s"epoch $controllerEpoch starting the become-follower transition for partition ${partition.topicPartition} with leader " +
          s"${partitionState.leader}")
      responseMap.put(partition.topicPartition, Errors.NONE)
    }

    val partitionsToMakeFollower: mutable.Set[Partition] = mutable.Set()
    try {
      partitionStates.foreachEntry { (partition, partitionState) =>
        val newLeaderBrokerId = partitionState.leader
        try {
          if (metadataCache.hasAliveBroker(newLeaderBrokerId)) {
            // Only change partition state when the leader is available
            if (partition.makeFollower(partitionState, highWatermarkCheckpoints, topicIds(partitionState.topicName))) {
              // Skip invoking onBecomingFollower listeners as the listeners are not registered for zk-based features.
              partitionsToMakeFollower += partition
            }
          } else {
            // The leader broker should always be present in the metadata cache.
            // If not, we should record the error message and abort the transition process for this partition
            stateChangeLogger.error(s"Received LeaderAndIsrRequest with correlation id $correlationId from " +
              s"controller $controllerId epoch $controllerEpoch for partition ${partition.topicPartition} " +
              s"(last update controller epoch ${partitionState.controllerEpoch}) " +
              s"but cannot become follower since the new leader $newLeaderBrokerId is unavailable.")
            // Create the local replica even if the leader is unavailable. This is required to ensure that we include
            // the partition's high watermark in the checkpoint file (see KAFKA-1647)
            partition.createLogIfNotExists(isNew = partitionState.isNew, isFutureReplica = false,
              highWatermarkCheckpoints, topicIds(partitionState.topicName))
          }
        } catch {
          case e: KafkaStorageException =>
            stateChangeLogger.error(s"Skipped the become-follower state change with correlation id $correlationId from " +
              s"controller $controllerId epoch $controllerEpoch for partition ${partition.topicPartition} " +
              s"(last update controller epoch ${partitionState.controllerEpoch}) with leader " +
              s"$newLeaderBrokerId since the replica for the partition is offline due to storage error $e")
            // If there is an offline log directory, a Partition object may have been created and have been added
            // to `ReplicaManager.allPartitions` before `createLogIfNotExists()` failed to create local replica due
            // to KafkaStorageException. In this case `ReplicaManager.allPartitions` will map this topic-partition
            // to an empty Partition object. We need to map this topic-partition to OfflinePartition instead.
            markPartitionOffline(partition.topicPartition)
            responseMap.put(partition.topicPartition, Errors.KAFKA_STORAGE_ERROR)
        }
      }

      // Stopping the fetchers must be done first in order to initialize the fetch
      // position correctly.
      replicaFetcherManager.removeFetcherForPartitions(partitionsToMakeFollower.map(_.topicPartition))
      stateChangeLogger.info(s"Stopped fetchers as part of become-follower request from controller $controllerId " +
        s"epoch $controllerEpoch with correlation id $correlationId for ${partitionsToMakeFollower.size} partitions")

      partitionsToMakeFollower.foreach { partition =>
        completeDelayedOperationsWhenNotPartitionLeader(partition.topicPartition, partition.topicId)
      }

      if (isShuttingDown.get()) {
        if (traceLoggingEnabled) {
          partitionsToMakeFollower.foreach { partition =>
            stateChangeLogger.trace(s"Skipped the adding-fetcher step of the become-follower state " +
              s"change with correlation id $correlationId from controller $controllerId epoch $controllerEpoch for " +
              s"partition ${partition.topicPartition} with leader ${partitionStates(partition).leader} " +
              "since it is shutting down")
          }
        }
      } else {
        // we do not need to check if the leader exists again since this has been done at the beginning of this process
        val partitionsToMakeFollowerWithLeaderAndOffset = partitionsToMakeFollower.map { partition =>
          val leaderNode = partition.leaderReplicaIdOpt match {
            case Some(leaderId) => metadataCache.getAliveBrokerNode(leaderId, config.interBrokerListenerName).orElse(Node.noNode())
            case None => Node.noNode()
          }
          val leader = new BrokerEndPoint(leaderNode.id(), leaderNode.host(), leaderNode.port())
          val log = partition.localLogOrException
          val fetchOffset = initialFetchOffset(log)
          partition.topicPartition -> InitialFetchState(topicIds(partition.topic), leader, partition.getLeaderEpoch, fetchOffset)
        }.toMap

        replicaFetcherManager.addFetcherForPartitions(partitionsToMakeFollowerWithLeaderAndOffset)
      }
    } catch {
      case e: Throwable =>
        stateChangeLogger.error(s"Error while processing LeaderAndIsr request with correlationId $correlationId " +
          s"received from controller $controllerId epoch $controllerEpoch", e)
        // Re-throw the exception for it to be caught in KafkaApis
        throw e
    }

    if (traceLoggingEnabled)
      partitionStates.keys.foreach { partition =>
        stateChangeLogger.trace(s"Completed LeaderAndIsr request correlationId $correlationId from controller $controllerId " +
          s"epoch $controllerEpoch for the become-follower transition for partition ${partition.topicPartition} with leader " +
          s"${partitionStates(partition).leader}")
      }

    partitionsToMakeFollower
  }

  private def updateTopicIdForFollowers(controllerId: Int,
                                        controllerEpoch: Int,
                                        partitions: Set[Partition],
                                        correlationId: Int,
                                        topicIds: String => Option[Uuid]): Unit = {
    val traceLoggingEnabled = stateChangeLogger.isTraceEnabled

    try {
      if (isShuttingDown.get()) {
        if (traceLoggingEnabled) {
          partitions.foreach { partition =>
            stateChangeLogger.trace(s"Skipped the update topic ID step of the become-follower state " +
              s"change with correlation id $correlationId from controller $controllerId epoch $controllerEpoch for " +
              s"partition ${partition.topicPartition} since it is shutting down")
          }
        }
      } else {
        val partitionsToUpdateFollowerWithLeader = mutable.Map.empty[TopicPartition, Int]
        partitions.foreach { partition =>
          partition.leaderReplicaIdOpt.foreach { leader =>
            if (metadataCache.hasAliveBroker(leader)) {
              partitionsToUpdateFollowerWithLeader += partition.topicPartition -> leader
            }
          }
        }
        replicaFetcherManager.maybeUpdateTopicIds(partitionsToUpdateFollowerWithLeader, topicIds)
      }
    } catch {
      case e: Throwable =>
        stateChangeLogger.error(s"Error while processing LeaderAndIsr request with correlationId $correlationId " +
          s"received from controller $controllerId epoch $controllerEpoch when trying to update topic IDs in the fetchers", e)
        // Re-throw the exception for it to be caught in KafkaApis
        throw e
    }
  }

  /**
   * From IBP 2.7 onwards, we send latest fetch epoch in the request and truncate if a
   * diverging epoch is returned in the response, avoiding the need for a separate
   * OffsetForLeaderEpoch request.
   */
  protected def initialFetchOffset(log: UnifiedLog): Long = {
    if (log.latestEpoch.isPresent)
      log.logEndOffset
    else
      log.highWatermark
  }

  // Visible for testing
  private[server] def maybeShrinkIsr(): Unit = {
    trace("Evaluating ISR list of partitions to see which replicas can be removed from the ISR")

    // Shrink ISRs for non offline partitions
    allPartitions.forEach { (topicPartition, _) =>
      if (isIsrShrinkEligible(topicPartition))
        onlinePartition(topicPartition).foreach(_.maybeShrinkIsr())
    }
  }

  /**
   * Returns true if the partition shrinks ISR for lag by classic rules: a classic partition, or a
   * partition whose classic-to-diskless switch is pending or in phase 1. In both, the ISR members' local
   * logs are the only complete copy of the classic prefix. While the switch is pending, the leader commits
   * the seal only once its high watermark reaches its frozen log end offset, so a follower that stops
   * fetching below it blocks the switch until the shrink removes it. In phase 1 the lag check stops at
   * `replicationStopOffset`, the seal, so the shrink measures lag on the prefix. A born-diskless or
   * phase-2 partition has no prefix to lag on.
   */
  private[server] def isIsrShrinkEligible(topicPartition: TopicPartition): Boolean =
    !_inklessMetadataView.isDisklessTopic(topicPartition.topic()) ||
      _inklessMetadataView.isClassicPrefixOnlyOnLocalDisks(topicPartition.topic(), topicPartition.partition())

  /**
   * Returns the offset at which follower replication of the partition stops, or `None` if it doesn't
   * stop. In phase 1 of the classic-to-diskless switch, it's the seal: the leader records a follower
   * fetch at or above the seal as a fetch at the seal. The leader epoch can start past the seal, for
   * example after an operator re-seal lowers the seal without a new leader epoch, or after a new leader
   * truncates a tail above the seal. `Partition` caps the ISR admission check at the seal, and its lag
   * check treats a follower recorded at or past the seal as caught up.
   */
  private[kafka] def replicationStopOffset(topicPartition: TopicPartition): Option[Long] =
    _inklessMetadataView.classicPrefixWaitingForUploadSeal(topicPartition)

  private[kafka] def consolidationLeaderEpoch(topicPartition: TopicPartition): Option[Int] =
    if (!consolidationEnabledFor(topicPartition.topic) ||
        _inklessMetadataView.isClassicPrefixOnlyOnLocalDisks(topicPartition.topic, topicPartition.partition)) {
      None
    } else {
      _inklessMetadataView.getDisklessLeaderEpoch(topicPartition) match {
        case PartitionRegistration.NO_DISKLESS_LEADER_EPOCH => Some(LeaderAndIsr.INITIAL_LEADER_EPOCH)
        case disklessLeaderEpoch => Some(disklessLeaderEpoch)
      }
    }

  private def leaderPartitionsIterator: Iterator[Partition] =
    onlinePartitionsIterator.filter(_.leaderLogIfLocal.isDefined)

  def getLogEndOffset(topicPartition: TopicPartition): Option[Long] =
    onlinePartition(topicPartition).flatMap(_.leaderLogIfLocal.map(_.logEndOffset))

  // Flushes the highwatermark value for all partitions to the highwatermark file
  def checkpointHighWatermarks(): Unit = {
    def putHw(logDirToCheckpoints: mutable.AnyRefMap[String, mutable.AnyRefMap[TopicPartition, JLong]],
              log: UnifiedLog): Unit = {
      val checkpoints = logDirToCheckpoints.getOrElseUpdate(log.parentDir,
        new mutable.AnyRefMap[TopicPartition, JLong]())
      checkpoints.put(log.topicPartition, log.highWatermark)
    }

    val logDirToHws = new mutable.AnyRefMap[String, mutable.AnyRefMap[TopicPartition, JLong]](
      allPartitions.size)
    onlinePartitionsIterator.foreach { partition =>
      partition.log.foreach(putHw(logDirToHws, _))
      partition.futureLog.foreach(putHw(logDirToHws, _))
    }

    for ((logDir, hws) <- logDirToHws) {
      try highWatermarkCheckpoints.get(logDir).foreach(_.write(hws.asJava))
      catch {
        case e: KafkaStorageException =>
          error(s"Error while writing to highwatermark file in directory $logDir", e)
      }
    }
  }

  def markPartitionOffline(tp: TopicPartition): Unit = replicaStateChangeLock synchronized {
    allPartitions.get(tp) match {
      case HostedPartition.Online(partition) =>
        allPartitions.put(tp, HostedPartition.Offline(Some(partition)))
        partition.markOffline()
      case _ =>
        allPartitions.put(tp, HostedPartition.Offline(None))
    }
  }

  /**
   * The log directory failure handler for the replica
   *
   * @param dir                     the absolute path of the log directory
   * @param notifyController        check if we need to send notification to the Controller (needed for unit test)
   */
  def handleLogDirFailure(dir: String, notifyController: Boolean = true): Unit = {
    if (!logManager.isLogDirOnline(dir))
      return
    // retrieve the UUID here because logManager.handleLogDirFailure handler removes it
    val uuid = logManager.directoryId(dir)
    warn(s"Stopping serving replicas in dir $dir with uuid $uuid because the log directory has failed.")
    replicaStateChangeLock synchronized {
      val newOfflinePartitions = onlinePartitionsIterator.filter { partition =>
        partition.log.exists { _.parentDir == dir }
      }.map(_.topicPartition).toSet

      val partitionsWithOfflineFutureReplica = onlinePartitionsIterator.filter { partition =>
        partition.futureLog.exists { _.parentDir == dir }
      }.toSet

      replicaFetcherManager.removeFetcherForPartitions(newOfflinePartitions)
      replicaAlterLogDirsManager.removeFetcherForPartitions(newOfflinePartitions ++ partitionsWithOfflineFutureReplica.map(_.topicPartition))
      consolidationFetcherManager.foreach(_.removeFetcherForPartitions(newOfflinePartitions))
      consolidationMetrics.foreach { metrics =>
        newOfflinePartitions.foreach(tp => metrics.unregisterPartition(tp))
      }

      partitionsWithOfflineFutureReplica.foreach(partition => partition.removeFutureLocalReplica(deleteFromLogDir = false))
      newOfflinePartitions.foreach { topicPartition =>
        markPartitionOffline(topicPartition)
      }
      newOfflinePartitions.map(_.topic).foreach { topic: String =>
        maybeRemoveTopicMetrics(topic)
      }
      highWatermarkCheckpoints = highWatermarkCheckpoints.filter { case (checkpointDir, _) => checkpointDir != dir }

      warn(s"Broker $localBrokerId stopped fetcher for partitions ${newOfflinePartitions.mkString(",")} and stopped moving logs " +
           s"for partitions ${partitionsWithOfflineFutureReplica.mkString(",")} because they are in the failed log directory $dir.")
    }
    logManager.handleLogDirFailure(dir)
    if (dir == new File(config.metadataLogDir).getAbsolutePath && config.processRoles.nonEmpty) {
      fatal(s"Shutdown broker because the metadata log dir $dir has failed")
      Exit.halt(1)
    }

    if (notifyController) {
      if (uuid.isDefined) {
        directoryEventHandler.handleFailure(uuid.get)
      } else {
        fatal(s"Unable to propagate directory failure disabled because directory $dir has no UUID")
        Exit.halt(1)
      }
    }
    warn(s"Stopped serving replicas in dir $dir")
  }

  def removeMetrics(): Unit = {
    ReplicaManager.MetricNames.foreach(metricsGroup.removeMetric)
  }

  def beginControlledShutdown(): Unit = {
    isInControlledShutdown = true
  }

  // High watermark do not need to be checkpointed only when under unit tests
  def shutdown(checkpointHW: Boolean = true): Unit = {
    info("Shutting down")
    removeMetrics()
    if (logDirFailureHandler != null)
      logDirFailureHandler.shutdown()
    replicaFetcherManager.shutdown()
    replicaAlterLogDirsManager.shutdown()
    // Stop the consolidation fetchers before their purgatory. A parked fetcher blocks (unbounded) in
    // DisklessLeaderEndPoint.awaitDelayedFetch until its op expires, and only the purgatory reaper can
    // expire it. Since that thread is non-interruptible, shutting the purgatory down first would strand
    // it forever, so the fetcher drain must run while delayedConsolidationFetchPurgatory is still alive.
    consolidationFetcherManager.foreach(_.shutdown())
    delayedFetchPurgatory.shutdown()
    delayedConsolidationFetchPurgatory.shutdown()
    delayedRemoteFetchPurgatory.shutdown()
    delayedRemoteListOffsetsPurgatory.shutdown()
    delayedProducePurgatory.shutdown()
    delayedDeleteRecordsPurgatory.shutdown()
    delayedShareFetchPurgatory.shutdown()
    if (checkpointHW)
      checkpointHighWatermarks()
    consolidationFetchHandler.foreach(_.close())
    consolidationMetrics.foreach(_.close())
    partitionRateTracker.close()
    replicaSelectorPlugin.foreach(_.close)
    removeAllTopicMetrics()
    addPartitionsToTxnManager.foreach(_.shutdown())
    inklessAppendHandler.foreach(_.close())
    inklessFetchHandler.foreach(_.close())
    inklessFetchOffsetHandler.foreach(_.close())
    inklessRetentionEnforcer.foreach(_.close())
    inklessConsolidationPruneMetrics.foreach(_.close())
    inklessFileCleaner.foreach(_.close())
    inklessTopicPurger.foreach(_.close())
    inklessDeleteRecordsInterceptor.foreach(_.close())
    inklessSharedState.foreach(_.close())
    info("Shut down completely")
  }

  private def removeAllTopicMetrics(): Unit = {
    val allTopics = new util.HashSet[String]
    allPartitions.forEach((partition, _) =>
      if (allTopics.add(partition.topic())) {
        brokerTopicStats.removeMetrics(partition.topic())
      })
  }

  protected def createReplicaFetcherManager(metrics: Metrics, time: Time, threadNamePrefix: Option[String], quotaManager: ReplicationQuotaManager) = {
    new ReplicaFetcherManager(config, this, metrics, time, threadNamePrefix, quotaManager, () => metadataCache.metadataVersion(), brokerEpochSupplier)
  }

  protected def createReplicaAlterLogDirsManager(quotaManager: ReplicationQuotaManager, brokerTopicStats: BrokerTopicStats) = {
    new ReplicaAlterLogDirsManager(config, this, quotaManager, brokerTopicStats, directoryEventHandler)
  }

  private def createReplicaSelector(metrics: Metrics): Option[Plugin[ReplicaSelector]] = {
    config.replicaSelectorClassName.map { className =>
      val tmpReplicaSelector: ReplicaSelector = Utils.newInstance(className, classOf[ReplicaSelector])
      tmpReplicaSelector.configure(config.originals())
      Plugin.wrapInstance(tmpReplicaSelector, metrics, ReplicationConfigs.REPLICA_SELECTOR_CLASS_CONFIG)
    }
  }

  def lastOffsetForLeaderEpoch(
    requestedEpochInfo: Seq[OffsetForLeaderTopic]
  ): Seq[OffsetForLeaderTopicResult] = {
    lazy val inklessFetchOffsetHandlerJob: Option[FetchOffsetHandler.Job] = inklessFetchOffsetHandler.map(_.createJob())
    var disklessOffsetForLeaderEpochRequested = false

    def localOffsetForLeaderEpoch(
      topicPartition: TopicPartition,
      offsetForLeaderPartition: OffsetForLeaderPartition,
      fetchOnlyFromLeader: Boolean = true
    ): EpochEndOffset = {
      getPartition(topicPartition) match {
        case HostedPartition.Online(partition) =>
          val currentLeaderEpochOpt =
            if (offsetForLeaderPartition.currentLeaderEpoch == RecordBatch.NO_PARTITION_LEADER_EPOCH)
              Optional.empty[Integer]
            else
              Optional.of[Integer](offsetForLeaderPartition.currentLeaderEpoch)

          partition.lastOffsetForLeaderEpoch(
            currentLeaderEpochOpt,
            offsetForLeaderPartition.leaderEpoch,
            fetchOnlyFromLeader = fetchOnlyFromLeader)

        case HostedPartition.Offline(_) =>
          new EpochEndOffset()
            .setPartition(offsetForLeaderPartition.partition)
            .setErrorCode(Errors.KAFKA_STORAGE_ERROR.code)

        case HostedPartition.None if metadataCache.contains(topicPartition) =>
          new EpochEndOffset()
            .setPartition(offsetForLeaderPartition.partition)
            .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code)

        case HostedPartition.None =>
          new EpochEndOffset()
            .setPartition(offsetForLeaderPartition.partition)
            .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code)
      }
    }

    // While the classic-to-diskless switch is pending, the metadata routing sends clients to any alive ISR
    // member. An in-sync follower answers too: its log holds every record below the leader's high
    // watermark, and a consumer validates a position at or below that offset.
    // A follower caches only the epochs of the batches it appends. It has no end offset for a later epoch,
    // such as the leader epoch of the switch, and a consumer reads an undefined end offset as a truncation.
    // The follower returns the retriable error for that epoch, as a replica outside the ISR does.
    def pendingSwitchOffsetForLeaderEpoch(
      topicPartition: TopicPartition,
      offsetForLeaderPartition: OffsetForLeaderPartition
    ): EpochEndOffset = {
      val isInSyncFollower = _inklessMetadataView.isReplicaInIsr(topicPartition, config.brokerId) &&
        !onlinePartition(topicPartition).exists(_.isLeader)
      // A request from a replica fetcher gets the same relaxed check, as it does once the seal is committed.
      // It can't reach the log of a follower: a fetcher sends its request with its leader epoch to the
      // leader of that epoch, and `Partition` rejects a leader epoch that differs from its own.
      val localResult = localOffsetForLeaderEpoch(
        topicPartition,
        offsetForLeaderPartition,
        fetchOnlyFromLeader = !isInSyncFollower)
      if (isInSyncFollower && localResult.errorCode == Errors.NONE.code &&
          localResult.endOffset == OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET) {
        new EpochEndOffset()
          .setPartition(topicPartition.partition)
          .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code)
      } else {
        localResult
      }
    }

    def disklessOffsetForLeaderEpoch(
      topicPartition: TopicPartition,
      offsetForLeaderPartition: OffsetForLeaderPartition,
      minEndOffset: Long = OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET
    ): () => EpochEndOffset = {
      if (offsetForLeaderPartition.leaderEpoch == OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH) {
        () => new EpochEndOffset()
          .setPartition(topicPartition.partition)
          .setErrorCode(Errors.NONE.code)
      } else inklessFetchOffsetHandlerJob match {
        case Some(job) =>
          disklessOffsetForLeaderEpochRequested = true
          val partitionRequest = new ListOffsetsPartition()
            .setPartitionIndex(topicPartition.partition)
            .setCurrentLeaderEpoch(LeaderAndIsr.INITIAL_LEADER_EPOCH)
            .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)

          val future = job.add(topicPartition, partitionRequest)
            .thenApply[EpochEndOffset](epochEndOffset => {
              val error = epochEndOffset.exception()
                .map[Errors](e => Errors.forException(e))
                .orElse(Errors.NONE)
              if (error == Errors.KAFKA_STORAGE_ERROR) {
                // Expected while the control plane is unavailable: a warning with the error code is
                // enough, unlike the stack trace an unrecognized failure gets below.
                warn(s"Error fetching offset for leader epoch from control plane for $topicPartition: $error")
              } else if (error != Errors.NONE) {
                warn(s"Error fetching offset for leader epoch from control plane for $topicPartition: $error",
                  epochEndOffset.exception().orElse(null))
              }
              val endOffset = epochEndOffset.timestampAndOffset()
                .map[Long](timestampAndOffset => math.max(timestampAndOffset.offset, minEndOffset))
                .orElse(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET)
              new EpochEndOffset()
                .setPartition(topicPartition.partition)
                .setErrorCode(error.code)
                .setLeaderEpoch(offsetForLeaderPartition.leaderEpoch)
                .setEndOffset(endOffset)
            })

          () => future.get()

        case None =>
          error(s"Cannot fetch offset for leader epoch from diskless partition $topicPartition: FetchOffsetHandler is not enabled")
          () => new EpochEndOffset()
            .setPartition(topicPartition.partition)
            .setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code)
            .setEndOffset(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET)
      }
    }

    val routedResponses = requestedEpochInfo.map { offsetForLeaderTopic =>
      val partitions = offsetForLeaderTopic.partitions.asScala.map { offsetForLeaderPartition =>
        val topic = offsetForLeaderTopic.topic
        val topicPartition = new TopicPartition(topic, offsetForLeaderPartition.partition)
        if (!_inklessMetadataView.isDisklessTopic(topic)) {
          () => localOffsetForLeaderEpoch(topicPartition, offsetForLeaderPartition)
        } else {
          _inklessMetadataView.getClassicToDisklessStartOffset(topicPartition) match {
            case PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING =>
              // Switch is still in progress: only the classic log has authoritative epoch data.
              () => pendingSwitchOffsetForLeaderEpoch(topicPartition, offsetForLeaderPartition)

            case PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET =>
              disklessOffsetForLeaderEpoch(topicPartition, offsetForLeaderPartition)

            case classicToDisklessStartOffset if classicToDisklessStartOffset >= 0L =>
              // The classic prefix is sealed at the switch offset, so any replica with the
              // complete local classic log can answer epoch lookups for that prefix. No other
              // replica answers them, the leader included.
              val hasCompleteLocalClassicPrefix = getPartition(topicPartition) match {
                case HostedPartition.Online(partition) =>
                  partition.log.exists(_.highWatermark >= classicToDisklessStartOffset)
                case _ => false
              }
              val localResult = localOffsetForLeaderEpoch(
                topicPartition,
                offsetForLeaderPartition,
                fetchOnlyFromLeader = !hasCompleteLocalClassicPrefix)
              val localError = Errors.forCode(localResult.errorCode)
              // Every classic epoch is below the diskless leader epoch of the seal commit, and every
              // diskless batch that a consumer fetches has that epoch or a later one. A partition
              // that switched before the registration kept that epoch has only the current one.
              val firstDisklessLeaderEpoch = _inklessMetadataView.getInitialDisklessLeaderEpoch(topicPartition) match {
                case PartitionRegistration.NO_DISKLESS_LEADER_EPOCH => _inklessMetadataView.getDisklessLeaderEpoch(topicPartition)
                case epoch => epoch
              }
              val requestedEpoch = offsetForLeaderPartition.leaderEpoch
              val hasFirstDisklessLeaderEpoch = firstDisklessLeaderEpoch != PartitionRegistration.NO_DISKLESS_LEADER_EPOCH
              val isDisklessEpoch = hasFirstDisklessLeaderEpoch && requestedEpoch >= firstDisklessLeaderEpoch
              val isClassicEpoch = hasFirstDisklessLeaderEpoch && requestedEpoch < firstDisklessLeaderEpoch &&
                requestedEpoch != OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH
              if (localError != Errors.NONE) {
                () => localResult
              } else if (isClassicEpoch && !hasCompleteLocalClassicPrefix) {
                // In phase 2 a leader can start with a log that ends below the seal, such as an empty
                // log on a reassigned replica, and consolidation rebuilds it from remote storage. Until
                // then its leader epoch cache doesn't cover the classic prefix, and `makeLeader` maps
                // the current leader epoch to its log end offset. A classic epoch would get an end
                // offset below the seal, and a consumer at or below the seal would truncate. The
                // consumer retries this error, as it does on a follower below the seal.
                recordClassicEpochLookupDeferral(topicPartition, requestedEpoch, classicToDisklessStartOffset)
                () => new EpochEndOffset()
                  .setPartition(topicPartition.partition)
                  .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code)
              } else if (!isDisklessEpoch &&
                  localResult.endOffset != OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET &&
                  localResult.endOffset <= classicToDisklessStartOffset) {
                // The requested epoch ends at or before the switch point, so the classic log answers it completely.
                () => localResult
              } else if (isClassicEpoch) {
                // A classic epoch ends at the seal at the latest. The local log has no end offset
                // for it if no cached epoch is greater, as on a follower that appended no batch
                // after the partition lost the records of that epoch. A classic tail past the seal
                // puts the end offset past the seal. The diskless end offset would tell a consumer
                // that read lost records to keep its position.
                () => new EpochEndOffset()
                  .setPartition(topicPartition.partition)
                  .setErrorCode(Errors.NONE.code)
                  .setLeaderEpoch(requestedEpoch)
                  .setEndOffset(classicToDisklessStartOffset)
              } else {
                // The classic log maps a diskless epoch to the seal, and a consumer past the seal
                // would truncate to that offset. A control-plane placeholder row reports an end
                // offset below the committed seal, so the seal is the floor.
                disklessOffsetForLeaderEpoch(topicPartition, offsetForLeaderPartition, classicToDisklessStartOffset)
              }

            case invalidClassicToDisklessStartOffset =>
              // classicToDisklessStartOffset < -2, should never happen, raise an error
              error(s"Cannot fetch offset for leader epoch from diskless partition $topicPartition: " +
                s"invalid classicToDisklessStartOffset $invalidClassicToDisklessStartOffset")
              () => new EpochEndOffset()
                .setPartition(topicPartition.partition)
                .setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code)
                .setEndOffset(OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH_OFFSET)
          }
        }
      }.toSeq
      offsetForLeaderTopic -> partitions
    }

    if (disklessOffsetForLeaderEpochRequested) {
      inklessFetchOffsetHandlerJob.foreach(_.start())
    }

    routedResponses.map { case (offsetForLeaderTopic, partitions) =>
      new OffsetForLeaderTopicResult()
        .setTopic(offsetForLeaderTopic.topic)
        .setPartitions(partitions.map(_.apply()).toList.asJava)
    }
  }

  def activeProducerState(requestPartition: TopicPartition): DescribeProducersResponseData.PartitionResponse = {
    getPartitionOrError(requestPartition) match {
      case Left(error) => new DescribeProducersResponseData.PartitionResponse()
        .setPartitionIndex(requestPartition.partition)
        .setErrorCode(error.code)
      case Right(partition) => partition.activeProducerState
    }
  }

  private[kafka] def getOrCreatePartition(tp: TopicPartition,
                                          delta: TopicsDelta,
                                          topicId: Uuid): Option[(Partition, Boolean)] = {
    getPartition(tp) match {
      case HostedPartition.Offline(offlinePartition) =>
        if (offlinePartition.flatMap(p => p.topicId).contains(topicId)) {
          stateChangeLogger.warn(s"Unable to bring up new local leader $tp " +
            s"with topic id $topicId because it resides in an offline log " +
            "directory.")
          None
        } else {
          stateChangeLogger.info(s"Creating new partition $tp with topic id " + s"$topicId." +
            s"A topic with the same name but different id exists but it resides in an offline log " +
            s"directory.")
          val partition = Partition(new TopicIdPartition(topicId, tp), time, this)
          allPartitions.put(tp, HostedPartition.Online(partition))
          Some(partition, true)
        }

      case HostedPartition.Online(partition) =>
        if (partition.topicId.exists(_ != topicId)) {
          // Note: Partition#topicId will be None here if the Log object for this partition
          // has not been created.
          throw new IllegalStateException(s"Topic $tp exists, but its ID is " +
            s"${partition.topicId.get}, not $topicId as expected")
        }
        Some(partition, false)

      case HostedPartition.None =>
        if (delta.image().topicsById().containsKey(topicId)) {
          stateChangeLogger.error(s"Expected partition $tp with topic id " +
            s"$topicId to exist, but it was missing. Creating...")
        } else {
          stateChangeLogger.info(s"Creating new partition $tp with topic id " +
            s"$topicId.")
        }
        // it's a partition that we don't know about yet, so create it and mark it online
        val partition = Partition(new TopicIdPartition(topicId, tp), time, this)
        allPartitions.put(tp, HostedPartition.Online(partition))
        Some(partition, true)
    }
  }

  /**
   * Apply a KRaft topic change delta.
   *
   * @param delta           The delta to apply.
   * @param newImage        The new metadata image.
   */
  def applyDelta(delta: TopicsDelta, newImage: MetadataImage): Unit = {
    // Before taking the lock, compute the local changes
    val localChanges = delta.localChanges(config.nodeId)
    val metadataVersion = newImage.features().metadataVersionOrThrow()

    replicaStateChangeLock.synchronized {
      // Handle deleted partitions. We need to do this first because we might subsequently
      // create new partitions with the same names as the ones we are deleting here.
      if (!localChanges.deletes.isEmpty) {
        val deletes = localChanges.deletes.asScala
          .map { tp =>
            val isCurrentLeader = Option(delta.image().getTopic(tp.topic()))
              .map(image => image.partitions().get(tp.partition()))
              .exists(partition => partition.leader == config.nodeId)
            val deleteRemoteLog = delta.topicWasDeleted(tp.topic()) && isCurrentLeader
            new StopPartition(tp, true, deleteRemoteLog, false)
          }
          .toSet
        stateChangeLogger.info(s"Deleting ${deletes.size} partition(s).")
        stopPartitions(deletes).foreachEntry { (topicPartition, e) =>
          if (e.isInstanceOf[KafkaStorageException]) {
            stateChangeLogger.error(s"Unable to delete replica $topicPartition because " +
              "the local replica for the partition is in an offline log directory")
          } else {
            stateChangeLogger.error(s"Unable to delete replica $topicPartition because " +
              s"we got an unexpected ${e.getClass.getName} exception: ${e.getMessage}")
          }
        }
        // The init tracking is keyed by topic name. An entry that outlives its partition retries forever
        // and blocks the switch of a later topic with the same name.
        initDisklessLogManager.foreach(manager => localChanges.deletes.forEach(tp => manager.removePartition(tp)))
      }

      // Handle partitions which we are now the leader or follower for.
      if (!localChanges.leaders.isEmpty || !localChanges.followers.isEmpty) {
        recreateSwitchedReplicasWithoutCommittedHistory(localChanges.leaders.asScala ++ localChanges.followers.asScala)
        val lazyOffsetCheckpoints = new LazyOffsetCheckpoints(this.highWatermarkCheckpoints.asJava)
        val leaderChangedPartitions = new mutable.HashSet[Partition]
        val followerChangedPartitions = new mutable.HashSet[Partition]
        if (!localChanges.leaders.isEmpty) {
          applyLocalLeadersDelta(leaderChangedPartitions, newImage, delta, lazyOffsetCheckpoints, localChanges.leaders.asScala, localChanges.directoryIds.asScala)
        }
        if (!localChanges.followers.isEmpty) {
          applyLocalFollowersDelta(followerChangedPartitions, newImage, delta, lazyOffsetCheckpoints, localChanges.followers.asScala, localChanges.directoryIds.asScala)
        }

        maybeAddLogDirFetchers(leaderChangedPartitions ++ followerChangedPartitions, lazyOffsetCheckpoints,
          name => Option(newImage.topics().getTopic(name)).map(_.id()))

        replicaFetcherManager.shutdownIdleFetcherThreads()
        replicaAlterLogDirsManager.shutdownIdleFetcherThreads()
        consolidationFetcherManager.foreach(_.shutdownIdleFetcherThreads())

        // Consolidation fetchers start in applyLocalLeadersDelta, before this call. The first
        // WAL-gap fetch can therefore see an unregistered partition here. DisklessLeaderEndPoint
        // retries with NOT_LEADER_OR_FOLLOWER until this registration runs and RLMM isReady.
        remoteLogManager.foreach(rlm => rlm.onLeadershipChange((leaderChangedPartitions.toSet: Set[TopicPartitionLog]).asJava, (followerChangedPartitions.toSet: Set[TopicPartitionLog]).asJava, localChanges.topicIds()))
      }

      if (metadataVersion.isDirectoryAssignmentSupported) {
        // We only want to update the directoryIds if DirectoryAssignment is supported!
        localChanges.directoryIds.forEach(maybeUpdateTopicAssignment)
      }
    }

    initDisklessLogOnControlPlane(delta, localChanges.leaders.asScala)
  }

  /**
   * Deletes and recreates the phase 2 replicas whose local logs don't hold a prefix of the committed history.
   *
   * The controller can elect any live replica in phase 2 and adds every live replica to the ISR without checking
   * its local log. A replica that led an older epoch can hold records that the next leader didn't have, and an
   * unclean election can discard records below its high watermark. Such a replica can also keep remote progress
   * for records that a truncation discarded. The broker keeps a log only if all of these hold:
   *
   *  - Its last record below the seal has the epoch that the phase 1 leader recorded with
   *    `classicPrefixInRemoteStorage`. Each epoch has one leader, so its history below the seal is the committed one.
   *  - Its records past the seal, if any, are consolidated diskless records.
   *  - Its highest offset in remote storage is below its log end offset.
   *  - Its future log, if any, ends in the epoch that the current log has at the same offset, or ends at or below
   *    the start of the current log.
   *
   * A log that the broker keeps only grows, so the broker checks a replica when it first applies the partition and
   * on every new leader epoch. The fetchers of these replicas restart after the transition, so the broker stops
   * them first and checks logs that no fetcher changes. It stops a failing replica as a partition deletion does, and
   * the transitions that follow create an empty replica. Consolidation then rebuilds the replica from remote
   * storage. Remote log tasks that still run hold the deleted log, so they can't update the new one.
   *
   * A storage error can stop the deletion before it reaches the future log, which then restarts the move. So if the
   * broker can't delete both logs or cancel the remote log tasks, it marks the replica offline, as it does after a
   * storage error in a transition.
   */
  private def recreateSwitchedReplicasWithoutCommittedHistory(
    partitions: Iterable[(TopicPartition, LocalReplicaChanges.PartitionInfo)]
  ): Unit = {
    val topicIdsToCheck = partitions.collect {
      case (tp, info) if consolidationActiveFor(tp) &&
        _inklessMetadataView.getLastClassicLeaderEpoch(tp) != PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH &&
        onlinePartition(tp).forall(_.getLeaderEpoch < info.partition.leaderEpoch) => tp -> info.topicId
    }.toMap
    if (topicIdsToCheck.isEmpty) return

    val partitionsToCheck = topicIdsToCheck.keySet
    replicaFetcherManager.removeFetcherForPartitions(partitionsToCheck)
    // Stopping the move fetcher waits for a running promotion of the future log and drops the responses it read.
    replicaAlterLogDirsManager.removeFetcherForPartitions(partitionsToCheck)
    consolidationFetcherManager.foreach(_.removeFetcherForPartitions(partitionsToCheck))
    val replicasToRecreate = partitionsToCheck.flatMap(tp => divergenceFromCommittedHistory(tp).map(tp -> _)).toMap
    if (replicasToRecreate.isEmpty) return

    replicasToRecreate.foreachEntry { (tp, reason) =>
      stateChangeLogger.warn(s"Recreating switched replica $tp because $reason. Consolidation rebuilds it from the " +
        "remote tier.")
    }
    stopPartitions(replicasToRecreate.keySet.map(tp => new StopPartition(tp, true, false, false)),
      keepRemoteLogMetadata = true).foreachEntry { (tp, e) =>
      stateChangeLogger.error(s"Marking switched replica $tp offline because the broker can't stop it: ${e.getMessage}", e)
      // getOrCreatePartition recreates an offline partition unless the offline entry has its topic ID.
      val offlinePartition = Partition(new TopicIdPartition(topicIdsToCheck(tp), tp), time, this)
      offlinePartition.markOffline()
      allPartitions.put(tp, HostedPartition.Offline(Some(offlinePartition)))
    }
  }

  private def divergenceFromCommittedHistory(tp: TopicPartition): Option[String] = {
    val seal = _inklessMetadataView.getClassicToDisklessStartOffset(tp)
    val lastClassicLeaderEpoch = _inklessMetadataView.getLastClassicLeaderEpoch(tp)
    val futureLog = logManager.getLog(tp, isFuture = true)
    logManager.getLog(tp) match {
      case None => futureLog.map(_ => "the broker holds a future log without a current log")
      case Some(log) =>
        val classicEnd = math.min(seal, log.logEndOffset)
        val classicEndEpoch = log.leaderEpochCache.epochForOffset(classicEnd - 1)
        if (log.logStartOffset < classicEnd && classicEndEpoch != OptionalInt.of(lastClassicLeaderEpoch)) {
          Some(s"its leader epoch cache maps ${classicEnd - 1} to $classicEndEpoch, but the classic prefix ends in " +
            s"leader epoch $lastClassicLeaderEpoch")
        } else if (log.logEndOffset > seal && !hasConsolidatedDisklessSuffixFromSeal(tp, log, seal)) {
          Some(s"its records from the seal $seal to ${log.logEndOffset} aren't consolidated diskless records")
        } else if (log.highestOffsetInRemoteStorage >= log.logEndOffset) {
          Some(s"its highest offset in remote storage ${log.highestOffsetInRemoteStorage} isn't below its log end " +
            s"offset ${log.logEndOffset}")
        } else {
          futureLog.filterNot(endsInSameEpoch(_, log)).map(future =>
            s"its future log ends at ${future.logEndOffset} outside the history of the current log")
        }
    }
  }

  // Retention or DeleteRecords can move the start of the current log to the end of a future log that waits behind
  // other moves, or past it. The current log then has no epoch for the last record of the future log, and none of
  // the records of the future log are in the current log. The move fetcher drops them on its next fetch.
  private def endsInSameEpoch(futureLog: UnifiedLog, log: UnifiedLog): Boolean = {
    val end = futureLog.logEndOffset
    futureLog.logStartOffset >= end || end <= log.logStartOffset || (end <= log.logEndOffset &&
      futureLog.leaderEpochCache.epochForOffset(end - 1) == log.leaderEpochCache.epochForOffset(end - 1))
  }

  /**
   * Reconcile a leader whose classic-to-diskless seal has already been committed.
   *
   * A committed seal is the first diskless offset and the classic prefix [0, seal) must be fully
   * present on any cleanly-elected leader. Once sealed, the local classic log cannot advance HW
   * naturally, so a leader promoted with a stale checkpointed HW must restore HW to the seal.
   *
   *  - LEO > seal: truncate down to the seal unless the local suffix [seal, LEO) is already
   *    materialized consolidated diskless data.
   *  - LEO == seal and HW < seal: advance HW to the seal so consumers can cross into diskless.
   *  - LEO < seal: fence offline, unless this is a consolidating diskless topic with remote
   *    storage enabled. In that case the classic prefix [0, seal) lives in the remote tier and
   *    can be rebuilt, so the partition is left online for the ConsolidationReconciler to
   *    rebuild from remote (the inline comment below carries the mechanism). Fencing here would
   *    preempt that recovery: the reconciler only sees online partitions. Before the controller
   *    records the prefix as in remote storage, the reconciler retries instead of rebuilding.
   *
   * Must run after makeLeader (so the log exists) and before any consolidation fetcher starts.
   */
  private def maybeReconcileSwitchedLeader(tp: TopicPartition,
                                           topicId: Uuid,
                                           newRegistration: PartitionRegistration): Unit = {
    val seal = newRegistration.classicToDisklessStartOffset
    if (seal < 0) return

    onlinePartition(tp).foreach { partition =>
      partition.log match {
        case Some(log) =>
          try {
            if (shouldTruncateSwitchedPartitionToSeal(tp, log, seal)) {
              stateChangeLogger.info(s"Truncating switched partition $tp from LEO ${log.logEndOffset} " +
                s"to classic-to-diskless start offset $seal")
              // Seal is the classicToDisklessStartOffset, the first offset owned by diskless storage.
              // truncateTo(seal) removes local entries with offset >= seal, leaving LEO = seal.
              // The last classic record is at offset seal - 1.
              partition.truncateTo(seal, isFuture = false)
            }
            if (partition.isLeader) {
              if (log.logEndOffset >= seal && log.highWatermark < seal) {
                log.maybeUpdateHighWatermark(seal)
                stateChangeLogger.info(s"Stale high watermark detected: advanced high watermark to seal offset $seal for " +
                  s"switched leader partition $tp")
              } else if (log.logEndOffset < seal) {
                if (consolidationActiveFor(tp) && log.remoteLogEnabled()) {
                  // The leader's local classic prefix was lost (full local-storage wipe / DR).
                  // [0, seal) lives in the remote tier, so leave the partition online and let the
                  // ConsolidationReconciler arm consolidation at the current LEO: the first fetch
                  // lands below the diskless WAL start, answers OFFSET_MOVED_TO_TIERED_STORAGE, and
                  // the tier-state machine rebuilds the log from remote.
                  stateChangeLogger.warn(s"Switched leader partition $tp is below the classic-to-diskless " +
                    s"seal $seal at LEO ${log.logEndOffset} with remote storage enabled; leaving online " +
                    s"for consolidation to rebuild the classic prefix from the remote tier.")
                } else {
                  val reason =
                    if (consolidationEnabledFor(tp.topic) && log.remoteLogEnabled())
                      "the classic-to-diskless switch is in phase 1, and only a leader that holds the whole " +
                        "classic prefix can request the classicPrefixInRemoteStorage flag. Move leadership to a " +
                        "replica that holds the prefix"
                    else
                      "the prefix is not recoverable from remote storage (no consolidation or remote storage on " +
                        "this broker)"
                  stateChangeLogger.error(s"Leader partition $tp has LEO ${log.logEndOffset} below the " +
                    s"classic-to-diskless seal $seal and the classic prefix [0, $seal) is locally incomplete: " +
                    s"$reason. Marking the partition offline.")
                  markPartitionOffline(tp)
                }
              }
            }
          } catch {
            case e: KafkaStorageException =>
              stateChangeLogger.error(s"Unable to reconcile switched partition $tp " +
                s"with topic ID $topicId due to a storage error ${e.getMessage}", e)
              markPartitionOffline(tp)
          }
        case None =>
          stateChangeLogger.warn(s"Skipping switched partition reconciliation for $tp " +
            s"with topic ID $topicId because the local log is not available")
      }
    }
  }

  /**
   * Rolls the active segment of a switched leader whose classic prefix isn't in remote storage yet.
   *
   * The remote log manager copies closed segments only. A replica that sealed behind the previous
   * leader keeps the tail of the prefix in its active segment, and a replica added after the seal
   * keeps all of it there. Consolidation then appends diskless records to that same segment, so the
   * log can end past the seal with the tail still active. Without this roll, the tail becomes
   * uploadable only when the segment rolls on size or age, which never happens on an idle topic.
   * The roll changes no offsets, and the log lock orders it with consolidation appends. Once the
   * active segment starts at or above the seal, this is a no-op, so it's safe to run on every
   * local-leader change, not only on become-leader. In phase 1 of the classic-to-diskless switch,
   * `maybeReconcileSwitchedLeader` fences a leader below the seal, so only a leader that holds the whole
   * prefix reaches the roll.
   *
   * Must run after `maybeReconcileSwitchedLeader`, which settles the log end offset against the seal.
   */
  private def maybeRollSwitchedLeaderForUpload(tp: TopicPartition,
                                               newRegistration: PartitionRegistration): Unit = {
    val seal = newRegistration.classicToDisklessStartOffset
    if (seal < 0 || newRegistration.classicPrefixInRemoteStorage) return

    onlinePartition(tp).filter(_.isLeader).foreach { partition =>
      partition.log.foreach { log =>
        try {
          val activeSegmentBaseOffset = log.activeSegment().baseOffset()
          if (log.logEndOffset >= seal && activeSegmentBaseOffset < seal) {
            stateChangeLogger.info(s"Rolling the active segment of switched leader partition $tp " +
              s"at LEO ${log.logEndOffset} (seal $seal, active segment base offset $activeSegmentBaseOffset) " +
              s"so the remote log manager can upload the classic prefix tail")
            log.roll()
          }
        } catch {
          case e @ (_: KafkaStorageException | _: IOException) =>
            stateChangeLogger.error(s"Unable to roll the active segment of switched leader partition $tp: ${e.getMessage}", e)
            markPartitionOffline(tp)
        }
      }
    }
  }

  /**
   * Deletes the local copy of the classic prefix once the classic-to-diskless switch reaches phase 2.
   *
   * The controller commits `classicPrefixInRemoteStorage` and adds every live replica to the ISR in the
   * same record, without checking their local copies. From then on no replica may serve or consolidate
   * from its local prefix, the leader included. Forced deletion keeps the log start offset and the leader
   * epoch cache: reads below the seal take the tiered path, and the leader can still check a follower's
   * divergence at the seal. A replica below the seal drops what it holds, and its classic fetcher
   * rebuilds the rest from remote storage.
   *
   * The leader sets the flag from its own view of remote storage, which a follower's remote log metadata
   * can trail. Until this broker's view covers a segment, a tiered read of it would answer
   * `OFFSET_OUT_OF_RANGE` and reset the consumer, so the segment stays local, reads of it get a
   * retriable error, and `retryDeferredClassicPrefixDeletions` retries the deletion.
   *
   * It's a no-op once the prefix is gone, so it runs on every local change and when the classic fetcher
   * evicts a partition at the seal. The eviction covers a follower that applies the flag before its
   * leader does: the follower deletes its prefix, then fetches the rest of it from a leader in phase 1.
   */
  def maybeDropLocalClassicPrefix(topicPartitions: Set[TopicPartition]): Unit =
    topicPartitions.foreach(tp => onlinePartition(tp).foreach(partition => maybeDropLocalClassicPrefix(partition)))

  private def maybeDropLocalClassicPrefix(partition: Partition): Unit = {
    val tp = partition.topicPartition
    maybeDropLocalClassicPrefix(partition,
      _inklessMetadataView.getClassicToDisklessStartOffset(tp),
      _inklessMetadataView.isClassicPrefixInRemoteStorage(tp))
  }

  private def maybeDropLocalClassicPrefix(tp: TopicPartition, newRegistration: PartitionRegistration): Unit = {
    onlinePartition(tp).foreach { partition =>
      maybeDropLocalClassicPrefix(partition, newRegistration.classicToDisklessStartOffset,
        newRegistration.classicPrefixInRemoteStorage)
    }
  }

  private def maybeDropLocalClassicPrefix(partition: Partition,
                                          seal: Long,
                                          classicPrefixInRemoteStorage: Boolean): Unit = {
    val tp = partition.topicPartition
    if (seal < 0 || !classicPrefixInRemoteStorage) {
      deferredClassicPrefixDeletions.remove(tp)
      return
    }

    partition.log match {
      case Some(log) if log.localLogStartOffset < Math.min(seal, log.logEndOffset) =>
        if (!log.remoteLogEnabled() || log.config.remoteLogCopyDisable) {
          deferredClassicPrefixDeletions.remove(tp)
          stateChangeLogger.warn(s"Keeping the local classic prefix of switched partition $tp below the " +
            s"seal $seal because remote log copy is disabled")
          return
        }
        try {
          val deletedSegments = log.forceDeleteLocalSegmentsBelow(seal)
          if (deletedSegments > 0) {
            stateChangeLogger.info(s"Forced deletion removed $deletedSegments local segment(s) below the " +
              s"classic-to-diskless seal $seal of $tp; the local log start offset is now ${log.localLogStartOffset}")
          }
          val prefixEnd = Math.min(seal, log.logEndOffset)
          val awaitsRemoteLogMetadata = log.localLogStartOffset < prefixEnd &&
            log.logStartOffset < prefixEnd && log.highestOffsetInRemoteStorage < prefixEnd - 1
          if (!awaitsRemoteLogMetadata) {
            deferredClassicPrefixDeletions.remove(tp)
          } else if (deferredClassicPrefixDeletions.add(tp)) {
            stateChangeLogger.info(s"Keeping the local classic prefix of switched partition $tp from " +
              s"${log.localLogStartOffset} until the remote log metadata on this broker covers it: the highest " +
              s"offset in remote storage is ${log.highestOffsetInRemoteStorage}, and the seal is $seal")
          }
        } catch {
          // Not markPartitionOffline: a fetcher thread runs this at eviction, and applyDelta joins idle
          // fetcher threads while it holds replicaStateChangeLock.
          case e: IOException =>
            deferredClassicPrefixDeletions.remove(tp)
            logDirFailureChannel.maybeAddOfflineLogDir(log.parentDir,
              s"Unable to delete the local classic prefix of switched partition $tp below the seal $seal", e)
          case e: KafkaStorageException =>
            // UnifiedLog has already reported the log directory, or a log directory move closed this log.
            deferredClassicPrefixDeletions.remove(tp)
            stateChangeLogger.error(s"Unable to delete the local classic prefix of switched partition $tp " +
              s"below the seal $seal: ${e.getMessage}", e)
        }
      case _ =>
        deferredClassicPrefixDeletions.remove(tp)
    }
  }

  private[server] def retryDeferredClassicPrefixDeletions(): Unit = {
    deferredClassicPrefixDeletions.asScala.foreach { tp =>
      onlinePartition(tp) match {
        case Some(partition) => maybeDropLocalClassicPrefix(partition)
        case None => deferredClassicPrefixDeletions.remove(tp)
      }
    }
  }

  private[server] def isClassicPrefixDeletionDeferred(tp: TopicPartition): Boolean =
    deferredClassicPrefixDeletions.contains(tp)

  /**
   * Returns true if a log directory move must not promote the future log yet: in phase 2 of the
   * classic-to-diskless switch, the caught-up future log still holds local classic prefix records that
   * the current log no longer holds. The read path refuses those records, so promoting would turn reads
   * that the current log serves from remote storage into retriable errors. First runs forced deletion on the future log. Both logs
   * live on this broker, so the future log inherits the remote storage progress of the current log.
   *
   * Only the log directory move thread appends to the future log, so its prefix can't grow back before
   * that thread promotes it. A storage error propagates and fails the partition in that thread.
   */
  def shouldDelayFutureReplicaPromotion(partition: Partition): Boolean = {
    val tp = partition.topicPartition
    if (!_inklessMetadataView.isDisklessTopic(tp.topic)) return false
    val seal = _inklessMetadataView.getClassicToDisklessStartOffset(tp)
    if (seal < 0 || !_inklessMetadataView.isClassicPrefixInRemoteStorage(tp)) return false

    (partition.log, partition.futureLog) match {
      case (Some(current), Some(future)) if future.logEndOffset == current.logEndOffset =>
        if (future.remoteLogEnabled() && !future.config.remoteLogCopyDisable) {
          future.updateHighestOffsetInRemoteStorage(current.highestOffsetInRemoteStorage)
          future.forceDeleteLocalSegmentsBelow(seal)
        }
        future.localLogStartOffset < Math.min(seal, future.logEndOffset) &&
          future.localLogStartOffset < current.localLogStartOffset
      case _ => false
    }
  }

  /**
   * Rolls the future log at the seal before a log directory move appends records at or above it. The move
   * copies what the current log returns into the active segment of the future log, so without the roll
   * one segment would contain both the end of the classic prefix and the start of the diskless suffix.
   * Forced deletion can't remove that segment, and promotion would wait until local retention deletes it.
   */
  def maybeRollFutureLogAtSeal(partition: Partition, fetchOffset: Long): Unit = {
    val tp = partition.topicPartition
    if (_inklessMetadataView.isDisklessTopic(tp.topic) &&
        fetchOffset == _inklessMetadataView.getClassicToDisklessStartOffset(tp))
      partition.futureLog.filter(_.activeSegment.size > 0).foreach(_.roll())
  }

  /**
   * Advances the high watermark of a phase 1 ISR member to the committed seal once its log reaches the seal.
   *
   * The caller checks the proof. In phase 1 the leader admits a replica to the ISR only after it fetched at the
   * seal through the classic fetcher, which truncates a divergent tail before it appends, and the leader requests
   * the seal only after its high watermark reaches its frozen log end offset. So an ISR member whose log reaches
   * the seal holds the committed prefix. In phase 2 the controller adds replicas to the ISR without checking their
   * logs, so a replica there keeps its high watermark and reconciles through a fetch instead.
   *
   * The follower normally learns the high watermark from a fetch response, but the response that carries it can
   * arrive after the follower applies the seal's leader epoch, and the fetcher drops it. The leader's fetch
   * session then leaves the sealed partition out of every later response, because nothing in it changes. Without
   * this step the follower keeps its stale high watermark until the next leader change and refuses
   * `OffsetsForLeaderEpoch` and `ListOffsets` for the classic prefix.
   */
  private def maybeAdvanceSwitchedFollowerHighWatermarkToSeal(tp: TopicPartition,
                                                              partition: Partition,
                                                              seal: Long): Unit = {
    if (seal < 0) return
    val log = partition.localLogOrException
    if (log.logEndOffset >= seal && log.highWatermark < seal) {
      log.maybeUpdateHighWatermark(seal)
      stateChangeLogger.info(s"Stale high watermark detected: advanced high watermark to seal offset $seal for " +
        s"switched follower partition $tp")
    }
  }

  /**
   * Reconcile a switched follower's local tail against the committed seal.
   *
   * Non-consolidating switched replicas must not retain local records at or above the seal.
   * Consolidating replicas may already have materialized valid diskless records locally, so preserve
   * the suffix only when the leader-epoch cache proves it belongs to the captured diskless epoch.
   */
  private def maybeTruncateSwitchedFollower(tp: TopicPartition,
                                            topicId: Uuid,
                                            newRegistration: PartitionRegistration): Unit = {
    val seal = newRegistration.classicToDisklessStartOffset
    if (seal < 0) return

    onlinePartition(tp).foreach { partition =>
      partition.log match {
        case Some(log) =>
          try {
            if (shouldTruncateSwitchedPartitionToSeal(tp, log, seal)) {
              stateChangeLogger.info(s"Truncating switched follower partition $tp from LEO ${log.logEndOffset} " +
                s"to classic-to-diskless start offset $seal")
              partition.truncateTo(seal, isFuture = false)
            }
          } catch {
            case e: KafkaStorageException =>
              stateChangeLogger.error(s"Unable to reconcile switched follower partition $tp " +
                s"with topic ID $topicId due to a storage error ${e.getMessage}", e)
              markPartitionOffline(tp)
          }
        case None =>
          stateChangeLogger.warn(s"Skipping switched follower partition reconciliation for $tp " +
            s"with topic ID $topicId because the local log is not available")
      }
    }
  }

  private def shouldTruncateSwitchedPartitionToSeal(tp: TopicPartition,
                                                    log: UnifiedLog,
                                                    seal: Long): Boolean = {
    log.logEndOffset > seal && !hasConsolidatedDisklessSuffixFromSeal(tp, log, seal)
  }

  /**
   * A consolidating replica may legitimately have materialized diskless records above the seal in
   * its local log. Preserve that suffix only when the local leader-epoch cache proves every local
   * epoch range above the seal belongs to the captured diskless leader epoch.
   */
  private def hasConsolidatedDisklessSuffixFromSeal(tp: TopicPartition,
                                                    log: UnifiedLog,
                                                    seal: Long): Boolean = {
    if (!consolidationEnabledFor(tp.topic)) {
      return false
    }

    val leo = log.logEndOffset
    if (leo <= seal) {
      return false
    }

    val disklessLeaderEpoch = _inklessMetadataView.getDisklessLeaderEpoch(tp)
    if (disklessLeaderEpoch == PartitionRegistration.NO_DISKLESS_LEADER_EPOCH) {
      return false
    }

    // The local log may no longer contain the seal offset itself after tiering/retention has
    // advanced localLogStartOffset. In that case, prove the suffix from the first still-local
    // offset. Any local offset at or above the seal must be in the captured diskless epoch E_d.
    val suffixStart = math.max(seal, log.localLogStartOffset())
    val epochAtSuffixStart = log.leaderEpochCache.epochForOffset(suffixStart)
    if (!epochAtSuffixStart.isPresent || epochAtSuffixStart.getAsInt != disklessLeaderEpoch) {
      return false
    }

    // LeaderEpochFileCache stores epoch ranges as start offsets. Once suffixStart is in E_d,
    // the suffix [suffixStart, LEO) is entirely consolidated diskless data if no later epoch
    // entry inside that range switches away from E_d.
    !log.leaderEpochCache.epochEntries().asScala.exists { entry =>
      entry.startOffset > suffixStart &&
        entry.startOffset < leo &&
        entry.epoch != disklessLeaderEpoch
    }
  }

  def startConsolidationFetchersForCaughtUpClassicPartitions(topicPartitions: Set[TopicPartition]): Unit = {
    consolidationReconciler.foreach(_.startConsolidationFetchersForCaughtUpClassicPartitions(topicPartitions))
  }

  def classicToDisklessStartOffset(topicPartition: TopicPartition): Long =
    _inklessMetadataView.getClassicToDisklessStartOffset(topicPartition)

  def disklessLeaderEpoch(topicPartition: TopicPartition): Int =
    _inklessMetadataView.getDisklessLeaderEpoch(topicPartition)

  def lastClassicLeaderEpoch(topicPartition: TopicPartition): Int =
    _inklessMetadataView.getLastClassicLeaderEpoch(topicPartition)

  /**
   * Whether a follower of a consolidating diskless topic is ready to be handed to the consolidation
   * fetcher rather than the classic ReplicaFetcher:
   *  - born-consolidated/born-diskless (seal == -1): no classic prefix to replicate, consolidate
   *    immediately;
   *  - switch pending (seal == -2): keep replicating the frozen classic prefix on the classic
   *    fetcher until the controller commits the seal;
   *  - switched (seal >= 0): only consolidate in phase 2 of the classic-to-diskless switch
   *    (`classicPrefixInRemoteStorage` set) and once the local LEO has reached the committed seal.
   *    In phase 1 the follower runs like a switched partition that doesn't consolidate. Below the
   *    seal it stays on the classic fetcher, which rebuilds the prefix from remote storage if the
   *    leader has tiered it, self-evicts at the seal, and hands off to consolidation in phase 2.
   * Non-consolidating topics are never routed to the consolidation fetcher.
   */
  private def isReadyForConsolidation(tp: TopicPartition, partition: Partition): Boolean = {
    if (!_inklessMetadataView.isConsolidatingDisklessTopic(tp.topic)) return false
    _inklessMetadataView.getClassicToDisklessStartOffset(tp) match {
      case PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET => true
      case PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING => false
      case committedSeal =>
        _inklessMetadataView.isClassicPrefixInRemoteStorage(tp) &&
          partition.localLogOrException.logEndOffset >= committedSeal
    }
  }

  private def initDisklessLogOnControlPlane(
    delta: TopicsDelta,
    localLeaders: mutable.Map[TopicPartition, LocalReplicaChanges.PartitionInfo]
  ): Unit = {
    initDisklessLogManager.foreach { manager =>
      localLeaders.foreachEntry { (tp, info) =>
        val partitionRegistration = info.partition
        if (partitionRegistration.classicToDisklessStartOffset >= 0) {
          val previousPartition = Option(delta.image().getTopic(info.topicId)).flatMap { topicImage =>
            Option(topicImage.partitions().get(tp.partition))
          }
          val disklessStartOffsetChanged = previousPartition.exists { previous =>
            previous.classicToDisklessStartOffset != partitionRegistration.classicToDisklessStartOffset
          }

          val becameLocalLeader = previousPartition.forall(_.leader != config.nodeId) &&
            partitionRegistration.leader == config.nodeId
          // Init Diskless Log on Control Plane if this broker is leader and either:
          // - classicToDisklessStartOffset changed in the metadata log: the first commit, or an
          //   operator re-seal that doesn't bump the leader epoch but moves the upload watch's seal
          // - this broker just became leader (failover with already-committed offset)
          val shouldInitOnControlPlane = disklessStartOffsetChanged || becameLocalLeader

          if (shouldInitOnControlPlane) {
            onlinePartition(tp) match {
              case Some(partition) if partition.isLeader =>
                val producerStates = partitionRegistration.disklessProducerStates.asScala.map { producerState =>
                  new InitDisklessLogProducerState(
                    producerState.producerId(),
                    producerState.producerEpoch(),
                    producerState.baseSequence(),
                    producerState.lastSequence(),
                    producerState.assignedOffset(),
                    producerState.batchMaxTimestamp()
                  )
                }.asJava
                manager.initOnControlPlane(
                  partition = partition,
                  topicId = info.topicId,
                  topicName = tp.topic,
                  classicToDisklessStartOffset = partitionRegistration.classicToDisklessStartOffset,
                  producerStates = producerStates,
                  classicPrefixInRemoteStorage = partitionRegistration.classicPrefixInRemoteStorage
                )
              case Some(_) =>
                stateChangeLogger.info(
                  s"Skipping diskless init on control plane for $tp because the partition is not a local leader."
                )
              case None =>
                stateChangeLogger.info(
                  s"Skipping diskless init on control plane for $tp because the partition is not online locally."
                )
            }
          }
        }
      }
    }
  }

  private def applyLocalLeadersDelta(
    changedPartitions: mutable.Set[Partition],
    newImage: MetadataImage,
    delta: TopicsDelta,
    offsetCheckpoints: OffsetCheckpoints,
    localLeaders: mutable.Map[TopicPartition, LocalReplicaChanges.PartitionInfo],
    directoryIds: mutable.Map[TopicIdPartition, Uuid]
  ): Unit = {
    stateChangeLogger.info(s"Transitioning ${localLeaders.size} partition(s) to " +
      "local leaders.")
    replicaFetcherManager.removeFetcherForPartitions(localLeaders.keySet)
    consolidationFetcherManager.foreach(_.removeFetcherForPartitions(localLeaders.keySet))

    val consolidatingDisklessPartitionsToStartFetching = new mutable.HashMap[TopicPartition, Partition]
    localLeaders.foreachEntry { (tp, info) =>
      val isDiskless = _inklessMetadataView.isDisklessTopic(tp.topic())
      val isConsolidatingDisklessTopic = consolidationActiveFor(tp)
      val existingPartition = onlinePartition(tp)
      // A pending classic-to-diskless switch must always seal+register below, even for a
      // consolidating topic (where isConsolidatingDisklessTopic is already true) and even in the
      // first delta after a restart, when no Partition exists yet. Otherwise the consolidating
      // branch would claim the partition, skip the seal, and strand the switch in
      // CLASSIC_TO_DISKLESS_SWITCH_PENDING until the next leader epoch. Consolidation starts later:
      // the seal commit starts phase 1, where isConsolidatingDisklessTopic stays false, and the
      // classicPrefixInRemoteStorage commit bumps the leader epoch, re-entering this method via
      // localChanges.leaders in phase 2.
      val isSwitchPending =
        info.partition.classicToDisklessStartOffset == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING
      if ((!isDiskless || isConsolidatingDisklessTopic) && !isSwitchPending) {
        getOrCreatePartition(tp, delta, info.topicId).foreach { case (partition, isNew) =>
          try {
            val state = info.partition.toLeaderAndIsrPartitionState(tp, isNew)
            val partitionAssignedDirectoryId = directoryIds.find(_._1.topicPartition() == tp).map(_._2)
            partition.makeLeader(state, offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)

            // A classic topic must never stay sealed. If this partition was sealed for a
            // classic-to-diskless switch that was then aborted, unseal it so classic produces resume.
            if (!isDiskless && partition.isSealed) {
              partition.unseal()
              initDisklessLogManager.foreach(_.removePartition(tp))
            }

            changedPartitions.add(partition)
            if (isConsolidatingDisklessTopic) {
              consolidatingDisklessPartitionsToStartFetching.put(tp, partition)
            }
          } catch {
            case e: KafkaStorageException =>
              stateChangeLogger.info(s"Skipped the become-leader state change for $tp " +
                s"with topic id ${info.topicId} due to a storage error ${e.getMessage}")
              consolidationFetcherManager.foreach(_.addFailedPartition(tp))
              // If there is an offline log directory, a Partition object may have been created by
              // `getOrCreatePartition()` before `createLogIfNotExists()` failed to create local replica due
              // to KafkaStorageException. In this case `ReplicaManager.allPartitions` will map this topic-partition
              // to an empty Partition object. We need to map this topic-partition to OfflinePartition instead.
              markPartitionOffline(tp)
          }
        }
      } else if (isSwitchPending || (existingPartition.isDefined && !isConsolidatingDisklessTopic)) {
        // Classic-to-diskless switch. The controller writes the diskless.enable=true
        // ConfigRecord and the per-partition PartitionChangeRecord (with
        // classicToDisklessStartOffset = CLASSIC_TO_DISKLESS_SWITCH_PENDING) in the
        // same atomic op so the partition shows up here in localChanges.leaders whenever
        // this broker is (or just became) the leader. A consolidating switch (diskless.enable
        // and remote.storage.enable flipped together) also lands here while the seal is pending
        // (isSwitchPending), so the seal+register runs before consolidation can start, and in
        // phase 1, where it leads the classic prefix like a non-consolidating switched partition.
        if (initDisklessLogManager.isEmpty) {
          error(s"Cannot proceed with classic to diskless switch for partition $tp: InitDisklessLogManager is not enabled.")
          return
        }

        try {
          val partitionAssignedDirectoryId = directoryIds.find(_._1.topicPartition() == tp).map(_._2)
          val leaderPartition = existingPartition match {
            case Some(partition) =>
              // Seal BEFORE makeLeader so:
              // - if this broker was already the leader, no further classic append can succeed after this point
              // - if this broker is being newly elected leader, the partition is sealed before
              //   it is ever placed in the leader role, guaranteeing that no produce request
              //   can be processed against the classic log by the new leader.
              partition.seal()
              partition.makeLeader(info.partition.toLeaderAndIsrPartitionState(tp, false), offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)
              Some(partition)
            case None if logManager.getLog(tp).isEmpty =>
              // Without a local log, makeLeader would create an empty one, and registerPartition would
              // propose its high watermark of 0 as the seal. The controller would commit it, and the
              // followers would truncate the classic prefix they hold.
              stateChangeLogger.warn(s"Skipping the become-leader state change for $tp with topic id " +
                s"${info.topicId} because the classic-to-diskless switch is pending and the broker has no " +
                "local log for the partition")
              None
            case None =>
              // First delta after a restart while the switch is pending. The local log only becomes
              // available after makeLeader, so the seal follows it. Produce can't append to the
              // classic log in between, because it answers REPLICA_NOT_AVAILABLE for a pending
              // partition before it reaches the log.
              getOrCreatePartition(tp, delta, info.topicId).map { case (partition, isNew) =>
                partition.makeLeader(info.partition.toLeaderAndIsrPartitionState(tp, isNew), offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)
                partition.seal()
                partition
              }
          }

          leaderPartition.foreach { partition =>
            if (isSwitchPending) {
              // Abort AFTER makeLeader so the markers carry the leader epoch in which this broker leads.
              // The seal already blocks produce, and registerPartition waits for HW == LEO, so the
              // proposed seal offset covers the markers. Abort only while the switch is pending: a
              // committed seal offset fixes the classic prefix, and a leader must not append to it.
              partition.abortOngoingTransactionsAsSealedLeader()
              initDisklessLogManager.foreach(_.registerPartition(partition, info.topicId()))
            }
            changedPartitions.add(partition)
          }
        } catch {
          case e: KafkaStorageException =>
            stateChangeLogger.info(s"Skipped the become-leader state change for transitioning partition $tp " +
              s"with topic id ${info.topicId} due to a storage error ${e.getMessage}")
            markPartitionOffline(tp)
        }
      } else if (logManager.getLog(tp).isDefined && !isConsolidatingDisklessTopic) {
        // Post-restart: diskless topic still has classic data on local disk (offsets < disklessStartOffset).
        // Create the Partition so classic data remains accessible for reads. A pending switch never
        // reaches this branch: the branch above handles it, so the seal here is always committed.
        getOrCreatePartition(tp, delta, info.topicId).foreach { case (partition, isNew) =>
          try {
            val state = info.partition.toLeaderAndIsrPartitionState(tp, isNew)
            val partitionAssignedDirectoryId = directoryIds.find(_._1.topicPartition() == tp).map(_._2)
            // makeLeader must precede seal() here: unlike the active-switch branch above (which
            // seals an already-online partition), this partition was just created by
            // getOrCreatePartition and its local log only becomes available after makeLeader.
            // The intervening window is harmless because the topic is already fully switched to
            // diskless, so produces route to the diskless path and never append to the classic
            // local log; seal() here just marks the partition sealed for the HW restore below.
            partition.makeLeader(state, offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)
            partition.seal()
            changedPartitions.add(partition)
          } catch {
            case e: KafkaStorageException =>
              stateChangeLogger.info(s"Skipped the become-leader state change for switched partition $tp " +
                s"with topic id ${info.topicId} due to a storage error ${e.getMessage}")
              markPartitionOffline(tp)
          }
        }
      }
    }

    // Reconcile switched leaders after makeLeader so promoted leaders with stale checkpointed HW
    // are immediately readable up to the seal, and corrupt/incomplete prefixes are fenced before
    // serving reads.
    localLeaders.foreachEntry { (tp, info) =>
      maybeReconcileSwitchedLeader(tp, info.topicId, info.partition)
      maybeRollSwitchedLeaderForUpload(tp, info.partition)
      maybeDropLocalClassicPrefix(tp, info.partition)
    }

    if (consolidatingDisklessPartitionsToStartFetching.nonEmpty) {
      // maybeReconcileSwitchedLeader above may have fenced a below-seal leader whose local log
      // cannot be rebuilt from remote. Skip any partition that is no longer online so the
      // reconciler does not dereference a fenced partition's local log.
      val onlineToStartFetching = consolidatingDisklessPartitionsToStartFetching.filter {
        case (tp, _) => onlinePartition(tp).isDefined
      }
      if (onlineToStartFetching.nonEmpty) {
        // Fetchers start before rlm.onLeadershipChange later in applyDelta. A WAL-gap fetch in
        // that window retries with NOT_LEADER_OR_FOLLOWER.
        consolidationReconciler.foreach(_.startConsolidationFetchers(onlineToStartFetching))
        stateChangeLogger.info(s"Started consolidating diskless fetchers as part of become-leader for ${onlineToStartFetching.size} partitions")
      }
    }
  }

  private def applyLocalFollowersDelta(
    changedPartitions: mutable.Set[Partition],
    newImage: MetadataImage,
    delta: TopicsDelta,
    offsetCheckpoints: OffsetCheckpoints,
    localFollowers: mutable.Map[TopicPartition, LocalReplicaChanges.PartitionInfo],
    directoryIds: mutable.Map[TopicIdPartition, Uuid]
  ): Unit = {
    stateChangeLogger.info(s"Transitioning ${localFollowers.size} partition(s) to " +
      "local followers.")
    val partitionsToStartFetching = new mutable.HashMap[TopicPartition, Partition]
    val partitionsToStopFetching = new mutable.HashMap[TopicPartition, Boolean]
    val followerTopicSet = new mutable.HashSet[String]
    localFollowers.foreachEntry { (tp, info) =>
      val isConsolidatingDisklessTopic = consolidationActiveFor(tp)
      if (_inklessMetadataView.isDisklessTopic(tp.topic())) {
        // Clean up classic-to-diskless switch tracking since only the leader drives classic-to-diskless switch.
        initDisklessLogManager.foreach(_.removePartition(tp))
        val seal = _inklessMetadataView.getClassicToDisklessStartOffset(tp)
        // Create the Partition (and a local log on the fly if missing) when either:
        //   (a) the broker already has classic data on disk -- typical post-restart case
        //       for a pre-existing replica; or
        //   (b) the topic has already been switched (seal >= 0) and this broker has been
        //       newly added to the replica set -- it needs a local log so it can fetch
        //       the classic-era prefix from another replica and serve reads below the
        //       seal if it ever takes over leadership.
        // For never-switched diskless topics (seal == -1) and switches still in
        // progress without a committed seal (seal == -2), a missing local log means
        // there is no classic data to expose on this broker, so we leave the partition
        // unmanaged here.
        if (!isConsolidatingDisklessTopic && (logManager.getLog(tp).isDefined || seal >= 0)) {
          getOrCreatePartition(tp, delta, info.topicId).foreach { case (partition, isNew) =>
            try {
              val state = info.partition.toLeaderAndIsrPartitionState(tp, isNew)
              val partitionAssignedDirectoryId = directoryIds.find(_._1.topicPartition() == tp).map(_._2)
              val isNewLeaderEpoch = partition.makeFollower(state, offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)
              // A follower seals without aborting open transactions. It replicates the leader's
              // ABORT markers, so its log contains only records that the leader wrote.
              partition.seal()
              changedPartitions.add(partition)
              val isOutOfIsr = !info.partition.isr.contains(config.brokerId)
              // In phase 1 of the classic-to-diskless switch, the leader shrinks ISR for lag, and a new
              // leader starts with no fetch state for this follower. One fetch at the seal records it, so
              // a follower that already stopped fetching doesn't fall out of ISR on every leader change.
              val isPhaseOne = seal >= 0 && !info.partition.classicPrefixInRemoteStorage
              if (isPhaseOne && !isOutOfIsr)
                maybeAdvanceSwitchedFollowerHighWatermarkToSeal(tp, partition, seal)
              // Skip during controlled shutdown: the leader will not expand ISR for a shutting-down
              // broker (isReplicaIsrEligible), and this replica is about to stop serving.
              if (seal >= 0 && !isInControlledShutdown &&
                (partition.localLogOrException.highWatermark < seal || isOutOfIsr ||
                  (isPhaseOne && isNewLeaderEpoch))) {
                // Schedule a catch-up fetch when the local HW is below the seal -- either
                // because we restarted with a stale HW (unclean shutdown) or because we
                // were just added as a replica and have an empty local log.
                // Also schedule one when this replica is caught up but out of ISR, so the leader
                // observes its fetch state and can expand ISR.
                // Eviction waits for ISR membership, not just for the seal -- see ReplicaFetcherThread.processPartitionData.
                partitionsToStartFetching.put(tp, partition)
              } else if (seal == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING && isNewLeaderEpoch) {
                // Switch is in flight: the leader has already sealed its log and
                // frozen the LEO, but the controller has not yet committed the seal
                // offset. Followers must keep replicating up to that frozen LEO via the
                // classic ReplicaFetcher. Reschedule on any leader-epoch change so a
                // leader move during PENDING doesn't strand replication on a fetcher
                // still pointing at the previous leader.
                partitionsToStartFetching.put(tp, partition)
              }
            } catch {
              case e: KafkaStorageException =>
                stateChangeLogger.error(s"Unable to create follower for switched partition $tp " +
                  s"with topic ID ${info.topicId} due to a storage error ${e.getMessage}", e)
                markPartitionOffline(tp)
            }
          }
        }
      }
      if (!_inklessMetadataView.isDisklessTopic(tp.topic()) || isConsolidatingDisklessTopic) {
        getOrCreatePartition(tp, delta, info.topicId).foreach { case (partition, isNew) =>
          try {
            followerTopicSet.add(tp.topic)

            // We always update the follower state.
            // - This ensure that a replica with no leader can step down;
            // - This also ensures that the local replica is created even if the leader
            //   is unavailable. This is required to ensure that we include the partition's
            //   high watermark in the checkpoint file (see KAFKA-1647).
            val state = info.partition.toLeaderAndIsrPartitionState(tp, isNew)
            val partitionAssignedDirectoryId = directoryIds.find(_._1.topicPartition() == tp).map(_._2)
            val isNewLeaderEpoch = partition.makeFollower(state, offsetCheckpoints, Some(info.topicId), partitionAssignedDirectoryId)

            if (isInControlledShutdown && (info.partition.leader == NO_LEADER ||
              !info.partition.isr.contains(config.brokerId))) {
              // During controlled shutdown, replica with no leaders and replica
              // where this broker is not in the ISR are stopped.
              partitionsToStopFetching.put(tp, false)
            } else if (isNewLeaderEpoch) {
              // Invoke the follower transition listeners for the partition.
              partition.invokeOnBecomingFollowerListeners()
              // Otherwise, fetcher is restarted if the leader epoch has changed.
              partitionsToStartFetching.put(tp, partition)
            }

            changedPartitions.add(partition)
          } catch {
            case e: KafkaStorageException =>
              stateChangeLogger.error(s"Unable to start fetching $tp " +
                s"with topic ID ${info.topicId} due to a storage error ${e.getMessage}", e)
              if (_inklessMetadataView.isConsolidatingDisklessTopic(tp.topic))
                consolidationFetcherManager.foreach(_.addFailedPartition(tp))
              else
                replicaFetcherManager.addFailedPartition(tp)
              // If there is an offline log directory, a Partition object may have been created by
              // `getOrCreatePartition()` before `createLogIfNotExists()` failed to create local replica due
              // to KafkaStorageException. In this case `ReplicaManager.allPartitions` will map this topic-partition
              // to an empty Partition object. We need to map this topic-partition to OfflinePartition instead.
              markPartitionOffline(tp)

            case e: Throwable =>
              stateChangeLogger.error(s"Unable to start fetching $tp " +
                s"with topic ID ${info.topicId} due to ${e.getClass.getSimpleName}", e)
              if (_inklessMetadataView.isConsolidatingDisklessTopic(tp.topic))
                consolidationFetcherManager.foreach(_.addFailedPartition(tp))
              else
                replicaFetcherManager.addFailedPartition(tp)
          }
        }
      }
    }

    // Truncate switched followers whose local log runs past the seal, unless the suffix is already
    // proven consolidated diskless data. This runs after makeFollower (so the log exists) and before
    // the fetchers below start, so fetchers initialize against the reconciled LEO. The fetch
    // decisions above key off the high watermark (which never exceeds the seal), so truncating here
    // does not change which partitions need a catch-up fetcher.
    localFollowers.foreachEntry { (tp, info) =>
      maybeTruncateSwitchedFollower(tp, info.topicId, info.partition)
      maybeDropLocalClassicPrefix(tp, info.partition)
    }
    partitionsToStartFetching.filterInPlace { case (tp, _) => onlinePartition(tp).isDefined }

    if (partitionsToStartFetching.nonEmpty) {
      // Stopping the fetchers must be done first in order to initialize the fetch
      // position correctly.
      // A consolidating diskless follower only joins the consolidation fetcher in phase 2 of the
      // classic-to-diskless switch, once its local log has reached the committed seal. While the
      // switch is pending, in phase 1, or while the log is below the seal, it must stay on the
      // classic ReplicaFetcher so it can catch up
      // from the leader; that fetcher self-evicts at the seal and, in phase 2, hands the partition off
      // to the consolidation reconciler (startConsolidationFetchersForCaughtUpClassicPartitions).
      // Routing a below-seal/pending partition straight to the reconciler would strand it: the
      // reconciler returns Retry and no classic fetcher would ever bring it up to the seal.
      val (consolidatingDisklessPartitionsToStartFetching, classicPartitionsToStartFetching) = partitionsToStartFetching.partition { case (tp, partition) =>
        isReadyForConsolidation(tp, partition)
      }
      // A follower outside the ISR can still be on its phase 1 classic fetcher when phase 2 of the
      // classic-to-diskless switch starts, so remove it from both fetchers.
      replicaFetcherManager.removeFetcherForPartitions(partitionsToStartFetching.keySet)
      consolidationFetcherManager.foreach(_.removeFetcherForPartitions(partitionsToStartFetching.keySet))
      stateChangeLogger.info(s"Stopped fetchers as part of become-follower for ${partitionsToStartFetching.size} partitions")

      val listenerName = config.interBrokerListenerName.value
      val partitionAndOffsets = new mutable.HashMap[TopicPartition, InitialFetchState]

      classicPartitionsToStartFetching.foreachEntry { (topicPartition, partition) =>
        val nodeOpt = partition.leaderReplicaIdOpt
          .flatMap(leaderId => Option(newImage.cluster.broker(leaderId)))
          .flatMap(_.node(listenerName).toScala)

        nodeOpt match {
          case Some(node) =>
            val log = partition.localLogOrException
            partitionAndOffsets.put(topicPartition, InitialFetchState(
              log.topicId.toScala,
              new BrokerEndPoint(node.id, node.host, node.port),
              partition.getLeaderEpoch,
              initialFetchOffset(log)
            ))
          case None =>
            stateChangeLogger.trace(s"Unable to start fetching $topicPartition with topic ID ${partition.topicId} " +
              s"from leader ${partition.leaderReplicaIdOpt} because it is not alive.")
        }
      }

      replicaFetcherManager.addFetcherForPartitions(partitionAndOffsets)
      consolidationReconciler.foreach(_.startConsolidationFetchers(consolidatingDisklessPartitionsToStartFetching))
      stateChangeLogger.info(s"Started fetchers as part of become-follower for ${partitionsToStartFetching.size} partitions")

      partitionsToStartFetching.foreach{ case (topicPartition, partition) =>
        completeDelayedOperationsWhenNotPartitionLeader(topicPartition, partition.topicId)}

      updateLeaderAndFollowerMetrics(followerTopicSet)
    }

    if (partitionsToStopFetching.nonEmpty) {
      val partitionsToStop = partitionsToStopFetching.map { case (tp, deleteLocalLog) => new StopPartition(tp, deleteLocalLog, false, false) }.toSet
      stopPartitions(partitionsToStop)
      stateChangeLogger.info(s"Stopped fetchers as part of controlled shutdown for ${partitionsToStop.size} partitions")
    }
  }

  private def maybeUpdateTopicAssignment(partition: TopicIdPartition, partitionDirectoryId: Uuid): Unit = {
    for {
      topicPartitionActualLog <- logManager.getLog(partition.topicPartition())
      topicPartitionActualDirectoryId <- logManager.directoryId(topicPartitionActualLog.dir.getParent)
      if partitionDirectoryId != topicPartitionActualDirectoryId
    } directoryEventHandler.handleAssignment(
      new common.TopicIdPartition(partition.topicId, partition.partition()),
      topicPartitionActualDirectoryId,
      "Applying metadata delta",
      () => ()
    )
  }

  def inklessMetadataView(): InklessMetadataView = _inklessMetadataView
}
