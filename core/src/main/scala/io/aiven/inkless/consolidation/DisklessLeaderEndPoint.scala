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

import io.aiven.inkless.consume.{FetchHandler, FetchOffsetHandler}
import kafka.server.{KafkaConfig, ReplicaManager}
import org.apache.kafka.server.quota.ReplicaQuota
import kafka.utils.Logging
import org.apache.kafka.common.errors.{KafkaStorageException, NotLeaderOrFollowerException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.EpochEndOffset
import org.apache.kafka.common.message.{FetchResponseData, OffsetForLeaderEpochRequestData}
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record.internal.FileRecords.TimestampAndOffset
import org.apache.kafka.common.record.internal.{MemoryRecords, MutableRecordBatch, Records}
import org.apache.kafka.common.requests.{FetchRequest, FetchResponse, ListOffsetsRequest, OffsetsForLeaderEpochResponse}
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.metadata.{LeaderAndIsr, PartitionRegistration}
import org.apache.kafka.server.common.{MetadataVersion, OffsetAndEpoch}
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.purgatory.TopicPartitionOperationKey
import org.apache.kafka.server.storage.log.{FetchIsolation, FetchParams, FetchPartitionData}
import org.apache.kafka.server.{LeaderEndPoint, PartitionFetchState, ReplicaFetch, ResultWithPartitions}
import org.apache.kafka.storage.internals.log.OffsetResultHolder.FileRecordsOrError
import org.apache.kafka.storage.internals.log.UnifiedLog

import java.util
import java.nio.ByteBuffer
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
 * Leader endpoint for consolidation fetching from Inkless (object storage) on this broker.
 * [[FetchHandler]] performs the same diskless fetch path as the broker's main fetch pipeline;
 * [[FetchOffsetHandler]] backs list-offsets style APIs used by [[kafka.server.AbstractFetcherThread]].
 *
 * Fetch and offset handler instances are owned by [[kafka.server.ReplicaManager]]; this class does not close them.
 */
class DisklessLeaderEndPoint(
  brokerEndPoint: BrokerEndPoint,
  fetchHandler: FetchHandler,
  fetchOffsetHandler: FetchOffsetHandler,
  replicaManager: ReplicaManager,
  brokerConfig: KafkaConfig,
  quota: ReplicaQuota,
  metadataVersionSupplier: () => MetadataVersion,
  brokerEpochSupplier: () => Long
) extends LeaderEndPoint with Logging {

  private val replicaId = brokerConfig.brokerId
  private val maxWait = brokerConfig.disklessConsolidationFetchMaxWaitMs
  private val minBytes = brokerConfig.disklessConsolidationFetchMinBytes
  private val maxBytes = brokerConfig.disklessConsolidationFetchResponseMaxBytes
  private val fetchSize = brokerConfig.disklessConsolidationFetchMaxBytes
  private val unsafeSegmentConfigWarnings = ConcurrentHashMap.newKeySet[TopicPartition]()
  // Snapshotted in buildFetch, which maybeFetch calls under partitionMapLock.
  // Carried into fetch() so a removeFetcher bump after the lock drops cannot be
  // adopted by this request's overlay.
  private val pendingRemotePrefixGenerations = new ConcurrentHashMap[TopicPartition, java.lang.Long]()

  override def isTruncationOnFetchSupported: Boolean = false

  override def initiateClose(): Unit = ()

  override def close(): Unit = ()

  override def brokerEndPoint(): BrokerEndPoint = brokerEndPoint

  override def fetch(fetchRequest: FetchRequest.Builder): util.Map[TopicPartition, FetchResponseData.PartitionData] = {
    val request = fetchRequest.build()
    val topicNames = new mutable.HashMap[Uuid, String]()
    request.data.topics.forEach { topic =>
      topicNames.put(topic.topicId, topic.topic)
    }
    val fetchInfos = request.fetchData(topicNames.asJava)
    // Missing capture is 0, which generationMatches rejects. A live read after
    // partitionMapLock drops would adopt a post-removal generation.
    val remotePrefixGenerations = fetchInfos.asScala.keys.iterator.map { tidp =>
      val tp = tidp.topicPartition
      val captured = pendingRemotePrefixGenerations.get(tp)
      tp -> (if (captured != null) captured.longValue() else 0L)
    }.toMap
    pendingRemotePrefixGenerations.clear()

    val fetchParams = new FetchParams(
      FetchRequest.FUTURE_LOCAL_REPLICA_ID,
      -1,
      // specific consolidation maxWait so the delayed operation parks idle partitions instead of hammering PG.
      maxWait.toLong,
      // minBytes drives completion only on the initial metadata probe.
      minBytes,
      request.maxBytes,
      FetchIsolation.LOG_END,
      Optional.empty()
    )

    val response = awaitDelayedFetch(fetchParams, fetchInfos)
    response.asScala.map { case (tp, data) =>
      val abortedTransactions = data.abortedTransactions.orElse(null)
      val lastStableOffset: Long = data.lastStableOffset.orElse(FetchResponse.INVALID_LAST_STABLE_OFFSET)
      // Enforce the segment-safe budget reserved in buildFetch, at physical-batch granularity.
      val partitionData = fetchInfos.get(tp)
      val records =
        if (data.error == Errors.NONE && partitionData != null)
          clampRecordsToSegment(data.records, partitionData.fetchOffset, partitionData.maxBytes)
        else
          data.records
      val fetchResponseData = new FetchResponseData.PartitionData()
        .setPartitionIndex(tp.topicPartition.partition)
        .setErrorCode(data.error.code)
        .setHighWatermark(data.highWatermark)
        .setLastStableOffset(lastStableOffset)
        .setAbortedTransactions(abortedTransactions)
        .setRecords(records)
      // set local LSO if possible instead of the diskless start offset that is data.logStartOffset
      replicaManager.getPartitionOrError(tp.topicPartition) match {
        case Left(error) =>
          // If we couldn't read the partition, then we won't be able to set the log start offset
          // of the unified log. If there is no error coming from diskless, then we can propagate
          // the error in the partition, but otherwise don't mask it.
          if (fetchResponseData.errorCode == Errors.NONE.code) {
            fetchResponseData.setErrorCode(error.code)
          }
          fetchResponseData.setLogStartOffset(UnifiedLog.UNKNOWN_OFFSET)
        case Right(partition) =>
          val localLogOpt = Try(partition.localLogOrException).toOption
          val crossTier = replicaManager.crossTierEarliestOffset(tp.topicPartition)
          val logStartOffset = localLogOpt match {
            case Some(localLog) =>
              // Prefer the control-plane cross-tier earliest as the whole-log start for a consolidating
              // partition. On a rebuilt leader the broker-local logStartOffset can sit above the true
              // cross-tier earliest: earlier data (the classic prefix [earliest, seal) of a switched
              // partition, or an already-reclaimed born-diskless prefix) lives only in the remote tier, yet
              // the local start was left higher by the switch/rebuild machinery. Reporting that local start
              // would reject reads of the surviving remote prefix as out-of-range, since the
              // OFFSET_MOVED_TO_TIERED_STORAGE gate below requires requestedOffset >= logStartOffset. The
              // cross-tier earliest is broker-agnostic and authoritative, and min() never advances past data
              // the local log still holds, so it is the safe whole-log start.
              if (crossTier.isPresent) Math.min(crossTier.getAsLong, localLog.logStartOffset)
              else localLog.logStartOffset
            case None =>
                    logger.warn("Local log unavailable for topic-partition {}, returning unknown log start offset", tp.topicPartition)
                    UnifiedLog.UNKNOWN_OFFSET
          }
          if (fetchResponseData.errorCode == Errors.NONE.code
            || fetchResponseData.errorCode == Errors.OFFSET_OUT_OF_RANGE.code) {
            // in case of an inconsistency log an error, set an unknown offset and also return unknown server error
            if (logStartOffset > data.highWatermark) {
              logger.error("Local log start offset ({}) is higher than high watermark ({}) for topic-partition {}, this may indicate a transient inconsistency during migration",
                logStartOffset, data.highWatermark, partition.topicPartition)
              fetchResponseData.setLogStartOffset(UnifiedLog.UNKNOWN_OFFSET)
              fetchResponseData.setErrorCode(Errors.UNKNOWN_SERVER_ERROR.code)
            } else {
              fetchResponseData.setLogStartOffset(logStartOffset)
              // `data.logStartOffset` is the diskless WAL start, advanced as the WAL is pruned.
              // Offsets in `[logStartOffset, disklessStartOffset)` live only in the remote tier
              // after consolidation prune. OFFSET_MOVED_TO_TIERED_STORAGE fires when RLMM has a
              // readable segment covering `disklessStartOffset - 1`, which is the offset
              // `TierStateMachine` looks up. Present-false leaves `OFFSET_OUT_OF_RANGE` when
              // `requestedOffset < walStartOffset` and `crossTier` is absent so
              // `handleOutOfRangeError` truncates onto the WAL start; otherwise it returns
              // `NOT_LEADER_OR_FOLLOWER` so the fetcher backs off instead of spinning below
              // `disklessStartOffset`. Empty (not ready, list failed, or a covering segment still
              // transitional) returns `NOT_LEADER_OR_FOLLOWER` so the fetcher retries at debug.
              // Fetchers start in applyLocalLeadersDelta before
              // rlm.onLeadershipChange, and isReady can stay false until __remote_log_metadata
              // catch-up. A switched partition's WAL starts at its classic log start until the
              // first prune moves it to the seal. The seal is the lowest diskless start.
              val walStartOffset = data.logStartOffset
              val disklessStartOffset = math.max(walStartOffset, replicaManager.classicToDisklessStartOffset(tp.topicPartition))
              val requestedOffset = Option(fetchInfos.get(tp)).map(_.fetchOffset).getOrElse(-1L)
              if (logStartOffset != UnifiedLog.UNKNOWN_OFFSET &&
                  requestedOffset >= logStartOffset &&
                  requestedOffset < disklessStartOffset) {
                localLogOpt.filter(_.remoteLogEnabled()).foreach { _ =>
                  val generation = remotePrefixGenerations.getOrElse(tp.topicPartition, 0L)
                  lazy val evidence = remoteConsolidatedPrefixEvidence(tp.topicPartition, disklessStartOffset)
                  if (crossTier.isPresent && crossTier.getAsLong >= disklessStartOffset) {
                    // Retention or DeleteRecords removed everything below the diskless start. The
                    // out-of-range reset starts the log at the cross-tier earliest. The fetcher doesn't
                    // rebuild a deleted prefix or wait for remote coverage that never comes.
                    replicaManager.markConsolidationRemotePrefixUnknown(tp.topicPartition, unknown = false, generation)
                    logger.debug("Offset {} for {} is below the cross-tier earliest {}, which is at or past the diskless start {}; " +
                      "returning OFFSET_OUT_OF_RANGE so the fetcher resets to the cross-tier earliest.",
                      requestedOffset, tp.topicPartition, crossTier.getAsLong, disklessStartOffset)
                    fetchResponseData.setErrorCode(Errors.OFFSET_OUT_OF_RANGE.code)
                    fetchResponseData.setRecords(MemoryRecords.EMPTY)
                  } else if (!evidence.isPresent) {
                    // leader.fetch() runs outside partitionMapLock. Alert semantics: the
                    // ConsolidationRemotePrefixUnknown row in docs/inkless/DISKLESS_CONSOLIDATION.md.
                    replicaManager.markConsolidationRemotePrefixUnknown(tp.topicPartition, unknown = true, generation)
                    logger.debug("RLMM has no readable coverage of {} for {} while the fetch offset {} sits in the WAL gap [{}, {}); " +
                      "returning NOT_LEADER_OR_FOLLOWER so the fetcher retries with backoff instead of truncating onto the WAL start.",
                      disklessStartOffset - 1, tp.topicPartition, requestedOffset, logStartOffset, disklessStartOffset)
                    fetchResponseData.setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code)
                    fetchResponseData.setRecords(MemoryRecords.EMPTY)
                  } else if (evidence.get.booleanValue) {
                    replicaManager.markConsolidationRemotePrefixUnknown(tp.topicPartition, unknown = false, generation)
                    logger.debug("Offset {} for {} is below the diskless WAL start {} but at/above the whole-log start {}; " +
                      "signalling OFFSET_MOVED_TO_TIERED_STORAGE to rebuild the consolidated remote prefix.",
                      requestedOffset, tp.topicPartition, disklessStartOffset, logStartOffset)
                    replicaManager.recordConsolidationTierRebuildRequest(tp.topicPartition)
                    fetchResponseData.setErrorCode(Errors.OFFSET_MOVED_TO_TIERED_STORAGE.code)
                    fetchResponseData.setRecords(MemoryRecords.EMPTY)
                  } else if (requestedOffset >= walStartOffset || crossTier.isPresent) {
                    // Either only the seal puts the offset below the diskless start, or cross-tier
                    // earliest is still below the diskless start. Leaving `OFFSET_OUT_OF_RANGE` here
                    // can't advance the fetcher onto the WAL: fetchEarliestOffset returns cross-tier
                    // earliest (< disklessStartOffset), so AbstractFetcherThread resets to
                    // max(crossTier, replicaEndOffset) < disklessStartOffset and re-fetches with no
                    // backoff. Return `NOT_LEADER_OR_FOLLOWER` so the fetcher backs off until RLMM
                    // reports coverage or cross-tier earliest advances past the WAL start.
                    replicaManager.markConsolidationRemotePrefixUnknown(tp.topicPartition, unknown = true, generation)
                    logger.debug("RLMM has no readable coverage of {} for {} while requestedOffset={} sits below disklessStart={} " +
                      "(walStart={}, crossTier={}). Returning NOT_LEADER_OR_FOLLOWER so the fetcher retries with backoff.",
                      disklessStartOffset - 1, tp.topicPartition, requestedOffset, disklessStartOffset, walStartOffset, crossTier)
                    fetchResponseData.setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code)
                    fetchResponseData.setRecords(MemoryRecords.EMPTY)
                  } else {
                    replicaManager.markConsolidationRemotePrefixUnknown(tp.topicPartition, unknown = false, generation)
                  }
                }
              }
            }
          } else {
            fetchResponseData.setLogStartOffset(UnifiedLog.UNKNOWN_OFFSET)
          }
      }
      tp.topicPartition -> fetchResponseData
    }.toMap.asJava
  }

  /**
   * Returns whether RLMM has a readable remote segment covering `disklessStartOffset - 1`.
   * Present-true: a `COPY_SEGMENT_FINISHED` segment covers that offset, so OFFSET_MOVED can rebuild.
   * Present-false: when RLMM is ready and has no such segment, the fetch stays
   * `OFFSET_OUT_OF_RANGE` if `requestedOffset < walStartOffset` and `crossTier` is absent, or
   * returns `NOT_LEADER_OR_FOLLOWER` if `requestedOffset >= walStartOffset` or `crossTier` is
   * still below `disklessStartOffset`.
   * Empty: RLMM is not ready, the query failed, or a covering segment is still transitional.
   */
  private def remoteConsolidatedPrefixEvidence(topicPartition: TopicPartition, disklessStartOffset: Long): Optional[java.lang.Boolean] = {
    replicaManager.hasReadableRemoteLogCoverage(topicPartition, disklessStartOffset - 1)
  }

  /**
   * Trim a fetched block toward the classic shape `returned <= maxBytes + one physical batch`, so the
   * follower's single append normally fits `segment.bytes`. This is a best-effort bound, not a guaranteed
   * invariant: see the caveat below.
   *
   * `buildFetch` only reserves the headroom (`maxBytes = segment.bytes - max.message.bytes`); it is not
   * enough alone because `find_batches` limits at *coordinate* granularity and always admits the
   * coordinate that crosses `maxBytes`, and a `commit_file_v2` coordinate coalesces many physical batches
   * into one row whose `byte_size` can far exceed `max.message.bytes` (up to `produce.buffer.max.bytes`).
   * That crossing coordinate, or the request's first coordinate (admitted unconditionally by the
   * request-level minOneMessage grant), can then overflow a small `segment.bytes` (a supported tuning,
   * e.g. for eager tiering) and fail the append.
   *
   * Re-applying the limit per physical batch keeps the overshoot to one batch. Do not let the serve path
   * emit a larger unit beyond `maxBytes` or this breaks again. Batches with `lastOffset < fetchOffset` are
   * dropped: a prior fetch may have truncated a coalesced coordinate mid-run and the follower re-fetches
   * into the same coordinate, so its already-appended prefix must not be re-served. At least one batch is
   * always emitted for progress.
   *
   * Caveat (the one-batch overshoot is NOT guaranteed `<= segment.bytes`): the always-emitted batch is bounded
   * by `max.message.bytes` only when produced under the current config. A batch produced when `max.message.bytes`
   * was higher and later lowered below `segment.bytes`, or a coalesced coordinate exceeding `segment.bytes`, is
   * emitted whole and fails the append with `RecordBatchTooLargeException`.
   * Not fatal: `ConsolidationFetcherThread` converts it to a retriable per-partition error 
   * (parks + retries, self-heals once `segment.bytes` is raised);
   * letting such a batch land without operator action is the outstanding fix (KC-345).
   */
  private def clampRecordsToSegment(records: Records, fetchOffset: Long, maxBytes: Int): Records = {
    val selected = new util.ArrayList[MutableRecordBatch]()
    var accumulated = 0
    var skippedPrefix = false
    var stoppedEarly = false
    val it = records.batches().iterator()
    while (it.hasNext && !stoppedEarly) {
      it.next() match {
        case batch: MutableRecordBatch =>
          if (batch.lastOffset() < fetchOffset) {
            skippedPrefix = true
          } else if (selected.isEmpty || accumulated < maxBytes) {
            // First eligible batch always taken; further batches only while bytes *before* them are
            // under budget, so overshoot is one batch at most.
            selected.add(batch)
            accumulated += batch.sizeInBytes()
          } else {
            stoppedEarly = true
          }
        case _ =>
          // Non-MutableRecordBatch is not expected for diskless; serve untrimmed rather than drop data.
          return records
      }
    }
    // Nothing trimmed: keep the original to preserve the ConcatenatedRecords zero-copy path.
    if (!skippedPrefix && !stoppedEarly) return records
    if (selected.isEmpty) return records
    val buffer = ByteBuffer.allocate(accumulated)
    selected.forEach(batch => batch.writeTo(buffer))
    buffer.flip()
    MemoryRecords.readableRecords(buffer)
  }

  /**
   * Run a [[DelayedConsolidationFetch]] on the broker's `delayedConsolidationFetchPurgatory`
   * and block the calling fetcher thread until it completes.
   * Park-and-wait when the diskless data is below `minBytes` and expire at `maxWaitMs`.
   */
  private def awaitDelayedFetch(
    fetchParams: FetchParams,
    fetchInfos: util.Map[TopicIdPartition, FetchRequest.PartitionData]
  ): util.Map[TopicIdPartition, FetchPartitionData] = {
    if (fetchInfos.isEmpty) return util.Map.of()

    val resultFuture = new CompletableFuture[util.Map[TopicIdPartition, FetchPartitionData]]()
    val delayedFetch = new DelayedConsolidationFetch(
      params = fetchParams,
      fetchInfos = fetchInfos,
      fetchHandler = fetchHandler,
      replicaManager = replicaManager,
      responseCallback = response => resultFuture.complete(response)
    )

    val watchKeys = new util.ArrayList[TopicPartitionOperationKey](fetchInfos.size)
    fetchInfos.keySet().forEach(tp => watchKeys.add(new TopicPartitionOperationKey(tp.topicPartition)))

    replicaManager.delayedConsolidationFetchPurgatory.tryCompleteElseWatch(delayedFetch, watchKeys)

    // Block until the op completes so only one fetch is in flight per fetcher (backpressure).
    // Unbounded on purpose: shutdown must stop the fetchers before the purgatory (see
    // ReplicaManager.shutdown), else the reaper never expires a parked op and this
    // non-interruptible thread is stranded.
    resultFuture.get()
  }

  override def fetchEarliestOffset(topicPartition: TopicPartition, currentLeaderEpoch: Int): OffsetAndEpoch =
    listDisklessOffset(topicPartition, currentLeaderEpoch, ListOffsetsRequest.EARLIEST_TIMESTAMP)

  override def fetchLatestOffset(topicPartition: TopicPartition, currentLeaderEpoch: Int): OffsetAndEpoch =
    listDisklessOffset(topicPartition, currentLeaderEpoch, ListOffsetsRequest.LATEST_TIMESTAMP)

  override def fetchEarliestLocalOffset(topicPartition: TopicPartition, currentLeaderEpoch: Int): OffsetAndEpoch =
    listDisklessOffset(topicPartition, currentLeaderEpoch, ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP)

  // Diskless topics don't use tiered storage's remote log manager, so there is no separate
  // "pending upload" offset to track; the consolidation fetch path never asks for one.
  override def fetchEarliestPendingUploadOffset(topicPartition: TopicPartition, currentLeaderEpoch: Int): OffsetAndEpoch =
    new OffsetAndEpoch(-1L, -1)

  private def listDisklessOffset(topicPartition: TopicPartition, currentLeaderEpoch: Int, timestamp: Long): OffsetAndEpoch = {
    val job = fetchOffsetHandler.createJob()
    if (!job.mustHandle(topicPartition.topic)) {
      throw Errors.UNKNOWN_TOPIC_OR_PARTITION.exception()
    }
    val partitionRequest = new ListOffsetsPartition()
      .setPartitionIndex(topicPartition.partition)
      .setCurrentLeaderEpoch(currentLeaderEpoch)
      .setTimestamp(timestamp)
    val future = job.add(topicPartition, partitionRequest)
    job.start()
    val holder = future.get()
    if (holder.hasException) {
      val cause = holder.exception().get()
      val err = Errors.forException(cause)
      if (err == Errors.KAFKA_STORAGE_ERROR) {
        // `FetchOffsetHandler` maps control-plane unavailability to `KafkaStorageException` for client
        // retriability. Rethrowing it here logs a misleading local-disk `KafkaStorageException` at
        // `ERROR` in `AbstractFetcherThread`. `AbstractFetcherThread` logs
        // `NotLeaderOrFollowerException` at `INFO` and retries with backoff.
        throw new NotLeaderOrFollowerException(
          s"Diskless storage or control plane unavailable while listing offset for $topicPartition: ${cause.getMessage}"
        )
      }
      throw err.exception()
    }
    val tao: TimestampAndOffset = holder.timestampAndOffset().get()
    val offset =
      if (timestamp == ListOffsetsRequest.LATEST_TIMESTAMP)
        atLeastCommittedSeal(topicPartition, tao.offset)
      else if (timestamp == ListOffsetsRequest.EARLIEST_LOCAL_TIMESTAMP)
        // The tier-state rebuild starts the local log here. Before the first prune of a switched
        // partition, the WAL start is still the classic log start, which remote storage holds.
        math.max(tao.offset, replicaManager.classicToDisklessStartOffset(topicPartition))
      else
        tao.offset
    val taoForEpoch =
      if (offset == tao.offset) tao
      else new TimestampAndOffset(tao.timestamp, offset, tao.leaderEpoch)
    new OffsetAndEpoch(offset, resolveLeaderEpoch(topicPartition, taoForEpoch))
  }

  /**
   * A control-plane placeholder row reports LATEST 0. If that is below the committed KRaft seal,
   * treating it as the leader LEO makes the consolidator truncate the classic prefix away (KC-387).
   * The seal is the first diskless offset, so it is the lowest LATEST that can be correct.
   */
  private def atLeastCommittedSeal(topicPartition: TopicPartition, offset: Long): Long = {
    val seal = replicaManager.classicToDisklessStartOffset(topicPartition)
    if (seal > 0 && offset < seal) {
      if (offset > 0) {
        warn(s"Control-plane offset $offset for $topicPartition is below the committed KRaft seal $seal; using the seal")
      } else {
        debug(s"Control-plane LATEST is 0 for $topicPartition, below the committed KRaft seal $seal; using the seal")
      }
      seal
    } else {
      offset
    }
  }

  /**
   * Resolve the leader epoch for a diskless list-offsets result.
   *
   * [[FetchOffsetHandler]] always stamps a placeholder `INITIAL_LEADER_EPOCH` (0), so
   * [[TimestampAndOffset.leaderEpoch]] cannot be trusted. When the partition has a seal and a captured
   * diskless leader epoch `E_d` and the offset is at/above the seal, it falls in the diskless region
   * `[seal, LEO)` that was tiered to remote under `E_d`, so return `E_d`. Otherwise (offsets below the
   * seal, or born-diskless / pre-switch partitions with no seal / no `E_d`) fall back to the placeholder.
   * This matters because returning 0 for a diskless-region offset makes the tier-state rebuild miss the
   * `E_d` segment and fail forever.
   */
  private def resolveLeaderEpoch(topicPartition: TopicPartition, tao: TimestampAndOffset): Int = {
    val seal = replicaManager.classicToDisklessStartOffset(topicPartition)
    val disklessLeaderEpoch = replicaManager.disklessLeaderEpoch(topicPartition)
    if (seal >= 0 &&
        disklessLeaderEpoch != PartitionRegistration.NO_DISKLESS_LEADER_EPOCH &&
        tao.offset >= seal) {
      disklessLeaderEpoch
    } else {
      tao.leaderEpoch.orElse(0)
    }
  }

  /**
   * Answers OffsetsForLeaderEpoch for diskless consolidating partitions so followers can perform
   * standard divergence truncation against the diskless leader.
   *
   * A switched partition's local log is laid out as a classic prefix `[logStart, seal)` carrying the
   * original classic leader epochs, followed by the diskless region `[seal, LEO)` stamped with the
   * diskless leader epoch `E_d` captured at the switch (see [[ConsolidationFetcherThread]]). Two cases:
   *   - queried epoch `< E_d`: the epoch belongs to the classic prefix, whose lineage on the diskless
   *     leader ends at the seal, so the end offset is the seal. A follower whose stale classic tail
   *     runs past the seal truncates back to it. Collapsing every classic epoch to the seal (rather
   *     than the start of the next epoch, as standard OffsetsForLeaderEpoch would) is correct only
   *     because the classic prefix `[logStart, seal)` is committed and identical across all replicas,
   *     so intra-prefix divergence cannot occur.
   *   - queried epoch `>= E_d` (or a born-diskless partition with no captured epoch): the end offset is
   *     the current diskless LEO, fetched via a LATEST list-offsets call.
   */
  override def fetchEpochEndOffsets(
    partitions: util.Map[TopicPartition, OffsetForLeaderEpochRequestData.OffsetForLeaderPartition]
  ): util.Map[TopicPartition, EpochEndOffset] = {
    if (partitions.isEmpty) {
      return util.Map.of()
    }

    val job = fetchOffsetHandler.createJob()
    val futures = mutable.Map.empty[TopicPartition, CompletableFuture[FileRecordsOrError]]
    // Partitions whose queried epoch resolves to the seal without needing a diskless list-offsets call.
    val sealEndOffsets = mutable.Map.empty[TopicPartition, Long]

    partitions.forEach { (tp, epochData) =>
      if (epochData.leaderEpoch != OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH && job.mustHandle(tp.topic)) {
        val seal = replicaManager.classicToDisklessStartOffset(tp)
        val disklessLeaderEpoch = replicaManager.disklessLeaderEpoch(tp)
        // Upgrade caveat: partitions switched before this change carry a seal but no E_d (no tag 102),
        // so they fall through to the LATEST-LEO branch and keep the old (no divergence truncation)
        // behavior until they are re-switched. This is a safe fallback, not a correctness regression.
        if (seal >= 0 &&
            disklessLeaderEpoch != PartitionRegistration.NO_DISKLESS_LEADER_EPOCH &&
            epochData.leaderEpoch < disklessLeaderEpoch) {
          sealEndOffsets.put(tp, seal)
        } else {
          val partitionRequest = new ListOffsetsPartition()
            .setPartitionIndex(tp.partition)
            .setCurrentLeaderEpoch(LeaderAndIsr.INITIAL_LEADER_EPOCH)
            .setTimestamp(ListOffsetsRequest.LATEST_TIMESTAMP)
          futures.put(tp, job.add(tp, partitionRequest))
        }
      }
    }

    job.start()

    partitions.asScala.map { case (tp, epochData) =>
      if (epochData.leaderEpoch == OffsetsForLeaderEpochResponse.UNDEFINED_EPOCH) {
        tp -> new EpochEndOffset()
          .setPartition(tp.partition)
          .setErrorCode(Errors.NONE.code)
      } else if (sealEndOffsets.contains(tp)) {
        tp -> new EpochEndOffset()
          .setPartition(tp.partition)
          .setErrorCode(Errors.NONE.code)
          .setLeaderEpoch(epochData.leaderEpoch)
          .setEndOffset(sealEndOffsets(tp))
      } else if (!futures.contains(tp)) {
        tp -> new EpochEndOffset()
          .setPartition(tp.partition)
          .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code)
      } else {
        try {
          val holder = futures(tp).get()
          val leaderEpoch = epochData.leaderEpoch
          if (holder.hasException) {
            val err = Errors.forException(holder.exception().get())
            tp -> new EpochEndOffset()
              .setPartition(tp.partition)
              .setErrorCode(err.code)
          } else {
            val endOffset = atLeastCommittedSeal(tp, holder.timestampAndOffset().get().offset)
            tp -> new EpochEndOffset()
              .setPartition(tp.partition)
              .setErrorCode(Errors.NONE.code)
              .setLeaderEpoch(leaderEpoch)
              .setEndOffset(endOffset)
          }
        } catch {
          case t: Throwable =>
            tp -> new EpochEndOffset()
              .setPartition(tp.partition)
              .setErrorCode(Errors.forException(t).code)
        }
      }
    }.toMap.asJava
  }

  override def buildFetch(partitions: util.Map[TopicPartition, PartitionFetchState]): ResultWithPartitions[Optional[ReplicaFetch]] = {
    if (quota.isQuotaExceeded) {
      new ResultWithPartitions(Optional.empty(), util.Set.of())
    } else {
      val partitionsWithError = mutable.Set[TopicPartition]()
      val requestMap = new util.LinkedHashMap[TopicPartition, FetchRequest.PartitionData]()
      pendingRemotePrefixGenerations.clear()

      partitions.forEach { (topicPartition, fetchState) =>
        if (fetchState.isReadyForFetch && !shouldFollowerThrottle(quota, fetchState, topicPartition)) {
          try {
            val localLog = replicaManager.localLogOrException(topicPartition)
            val logStartOffset = localLog.logStartOffset
            val logConfig = localLog.config
            // Reserve headroom for the follower append; clampRecordsToSegment enforces it per batch in
            // fetch() (find_batches limits at coordinate granularity and a coalesced coordinate can
            // overshoot by more than one batch). See clampRecordsToSegment.
            val maxOvershootBytes = math.min(logConfig.maxMessageSize, logConfig.segmentSize - 1)
            val segmentSafeFetchSize = math.max(1, logConfig.segmentSize - maxOvershootBytes)
            val partitionFetchSize = math.min(fetchSize, segmentSafeFetchSize)
            if (logConfig.maxMessageSize >= logConfig.segmentSize && unsafeSegmentConfigWarnings.add(topicPartition)) {
              logger.warn("Topic-partition {} has max.message.bytes ({}) >= segment.bytes ({}). " +
                "Consolidation fetch maxBytes is clamped to {} byte(s) to leave whole-batch overshoot headroom; " +
                "increase segment.bytes above max.message.bytes for normal consolidation throughput.",
                topicPartition, logConfig.maxMessageSize, logConfig.segmentSize, partitionFetchSize)
            }
            val lastFetchedEpoch = Optional.empty[Integer]()
            requestMap.put(
              topicPartition,
              new FetchRequest.PartitionData(
                fetchState.topicId().orElse(Uuid.ZERO_UUID),
                fetchState.fetchOffset(),
                logStartOffset,
                partitionFetchSize,
                Optional.of(fetchState.currentLeaderEpoch()),
                lastFetchedEpoch
              )
            )
            pendingRemotePrefixGenerations.put(
              topicPartition,
              Long.box(replicaManager.consolidationRemotePrefixGeneration(topicPartition))
            )
          } catch {
            // UnknownTopicOrPartitionException from localLogOrException when partition is
            // deleted from allPartitions before the fetcher's partitionStates is cleaned up.
            case e @ (_: KafkaStorageException | _: UnknownTopicOrPartitionException) =>
              logger.info("Partition {} unavailable during buildFetch: {}", topicPartition, e.getMessage)
              partitionsWithError += topicPartition
          }
        }
      }

      val fetchRequestOpt = if (requestMap.isEmpty) {
        Optional.empty[ReplicaFetch]()
      } else {
        val metadataVersion = metadataVersionSupplier()
        val canUseTopicIds = requestMap.asScala.values.forall(_.topicId != Uuid.ZERO_UUID)
        val version: Short =
          if (!canUseTopicIds) 12
          else metadataVersion.fetchRequestVersion
        val requestBuilder = FetchRequest.Builder
          .forReplica(version, replicaId, brokerEpochSupplier(), maxWait, minBytes, requestMap)
          .setMaxBytes(maxBytes)
        Optional.of(new ReplicaFetch(requestMap, requestBuilder))
      }

      new ResultWithPartitions(fetchRequestOpt, partitionsWithError.asJava)
    }
  }

  private def shouldFollowerThrottle(quota: ReplicaQuota, fetchState: PartitionFetchState, topicPartition: TopicPartition): Boolean = {
    !fetchState.isReplicaInSync() && quota.isThrottled(topicPartition) && quota.isQuotaExceeded
  }
}
