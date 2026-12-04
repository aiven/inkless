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

import io.aiven.inkless.common.SharedState
import io.aiven.inkless.control_plane.{AdvanceCrossTierLogStartOffsetRequest, AdvanceCrossTierLogStartOffsetResponse, ControlPlaneUnavailableException}
import kafka.server.metadata.InklessMetadataView
import kafka.utils.Logging
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.message.DeleteRecordsResponseData.DeleteRecordsPartitionResult
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.requests.{DeleteRecordsRequest, DeleteRecordsResponse}

import java.util.ArrayList
import scala.collection.{Map, mutable}

object CrossTierDeleteRecords extends Logging {
  /**
   * Returns replacement delete results after advancing the control-plane cross-tier earliest offset.
   * Failed results contain an error and an invalid low watermark. The caller can retry. A partition absent
   * from the result keeps its original result, such as one that the control plane doesn't track yet.
   * A delete below the current `EARLIEST` leaves it unchanged.
   *
   * The stored offset keeps the delete low watermark and `ListOffsets(EARLIEST)` in agreement on every
   * broker. `RemoteLogManager` also uses this control-plane value as its remote cleanup floor for
   * consolidating partitions and defers cleanup while the value is unavailable. This operation doesn't
   * delete data itself. The control-plane call is synchronous because `DeleteRecords` is infrequent.
   */
  def advance(sharedState: SharedState,
              metadataView: InklessMetadataView,
              response: Map[TopicPartition, DeleteRecordsPartitionResult],
              offsetPerPartition: Map[TopicPartition, Long]): Map[TopicPartition, DeleteRecordsPartitionResult] = {
    // A pending switch routes `HIGH_WATERMARK` deletes only to the local log. Its low watermark can be
    // `UNKNOWN_OFFSET`. The negative-offset check preserves the result without advancing the offset.
    val requests = new ArrayList[AdvanceCrossTierLogStartOffsetRequest]()
    val partitionsInOrder = mutable.ArrayBuffer.empty[TopicPartition]
    val unresolvedReplacements = mutable.Map.empty[TopicPartition, DeleteRecordsPartitionResult]
    response.foreach { case (topicPartition, result) =>
      if (result.errorCode == Errors.NONE.code &&
        metadataView.isConsolidatingDisklessTopic(topicPartition.topic)) {
        val requested = offsetPerPartition.getOrElse(topicPartition, DeleteRecordsRequest.HIGH_WATERMARK)
        val convertedOffset = if (requested == DeleteRecordsRequest.HIGH_WATERMARK) result.lowWatermark else requested
        val topicId = metadataView.getTopicId(topicPartition.topic)
        if (topicId == null || topicId.equals(Uuid.ZERO_UUID)) {
          error(s"Can't advance cross-tier log start offset for $topicPartition: missing topic id $topicId")
          unresolvedReplacements += topicPartition ->
            advanceFailureResult(topicPartition, Errors.UNKNOWN_TOPIC_OR_PARTITION)
        } else if (convertedOffset < 0) {
          debug(s"Skipping cross-tier log start offset advance for $topicPartition: offset $convertedOffset, keeping its delete result")
        } else {
          partitionsInOrder += topicPartition
          requests.add(new AdvanceCrossTierLogStartOffsetRequest(topicId, topicPartition.partition, convertedOffset))
        }
      }
    }

    if (requests.isEmpty) {
      return unresolvedReplacements.toMap
    }

    val advanced = try {
      val responses = sharedState.controlPlane().advanceCrossTierLogStartOffset(requests)
      if (responses.size() != requests.size()) {
        throw new IllegalStateException(
          s"Expected ${requests.size()} advance responses but got ${responses.size()}")
      }
      val replacements = mutable.Map.empty[TopicPartition, DeleteRecordsPartitionResult]
      val cacheWrites = mutable.ArrayBuffer.empty[(TopicIdPartition, Long)]
      for (i <- 0 until responses.size()) {
        val topicPartition = partitionsInOrder(i)
        val advanceResponse = responses.get(i)
        if (advanceResponse.errors() == Errors.NONE &&
          advanceResponse.remoteLogStartOffset() != AdvanceCrossTierLogStartOffsetResponse.NO_OFFSET) {
          val stored = advanceResponse.remoteLogStartOffset()
          cacheWrites += new TopicIdPartition(requests.get(i).topicId(), topicPartition.partition, topicPartition.topic) -> stored
          replacements += topicPartition -> new DeleteRecordsPartitionResult()
            .setPartitionIndex(topicPartition.partition)
            .setLowWatermark(stored)
            .setErrorCode(Errors.NONE.code)
        } else if (advanceResponse.errors() == Errors.UNKNOWN_TOPIC_OR_PARTITION) {
          debug(s"Control plane doesn't track $topicPartition yet, keeping its delete result")
        } else if (advanceResponse.errors() != Errors.NONE) {
          error(s"Failed to advance cross-tier log start offset for $topicPartition: ${advanceResponse.errors()}")
          replacements += topicPartition -> advanceFailureResult(topicPartition, Errors.UNKNOWN_SERVER_ERROR)
        } else {
          error(s"Control plane advanced the cross-tier log start offset for $topicPartition but returned no stored offset")
          replacements += topicPartition -> advanceFailureResult(topicPartition, Errors.UNKNOWN_SERVER_ERROR)
        }
      }
      // Stage cache writes until validation finishes, so malformed responses don't leave partial entries.
      cacheWrites.foreach { case (topicIdPartition, stored) =>
        sharedState.crossTierLogStartCache().put(topicIdPartition, stored)
      }
      replacements.toMap
    } catch {
      case e: Exception =>
        // Catch Exception rather than Throwable so fatal errors, such as OutOfMemoryError, propagate.
        error(s"Failed to advance cross-tier log start offset for ${partitionsInOrder.mkString(", ")}", e)
        val errorCode = e match {
          case _: ControlPlaneUnavailableException => Errors.KAFKA_STORAGE_ERROR
          case _ => Errors.UNKNOWN_SERVER_ERROR
        }
        partitionsInOrder.map(tp => tp -> advanceFailureResult(tp, errorCode)).toMap
    }
    unresolvedReplacements.toMap ++ advanced
  }

  private def advanceFailureResult(topicPartition: TopicPartition, error: Errors): DeleteRecordsPartitionResult =
    new DeleteRecordsPartitionResult()
      .setPartitionIndex(topicPartition.partition)
      .setLowWatermark(DeleteRecordsResponse.INVALID_LOW_WATERMARK)
      .setErrorCode(error.code)
}
