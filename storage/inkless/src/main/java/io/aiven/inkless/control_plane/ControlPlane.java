/*
 * Inkless
 * Copyright (C) 2024 - 2025 Aiven OY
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
package io.aiven.inkless.control_plane;

import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.Time;

import java.io.Closeable;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.config.InklessConfig;

public interface ControlPlane extends Closeable, Configurable {
    List<CommitBatchResponse> commitFile(
            String objectKey,
            ObjectFormat format,
            int uploaderBrokerId,
            long fileSize,
            List<CommitBatchRequest> batches);

    /**
     * Find batches for the given partition requests.
     *
     * @param findBatchRequests the list of partition requests
     * @param fetchMaxBytes maximum bytes to fetch across all partitions
     * @param maxBatchesPerPartition maximum batches per partition to return
     * @return list of responses, one per request, in the same order as the requests.
     *         The contract requires that responses[i] corresponds to findBatchRequests[i] for all i.
     */
    List<FindBatchResponse> findBatches(
        List<FindBatchRequest> findBatchRequests,
        int fetchMaxBytes,
        int maxBatchesPerPartition
    );

    void createTopicAndPartitions(Set<CreateTopicAndPartitionsRequest> requests);

    /**
     * Initialize diskless logs for classic-to-diskless switch.
     * <p>
     * An error is returned if the diskless log is already initialized.
     * This method should only be called by the leader of the partition after the disklessStartOffset
     * has been successfully stored in the KRaft metadata.
     *
     * @param requests the list of initialization requests
     * @return list of responses, one per request, in the same order as the requests.
     */
    List<InitDisklessLogResponse> initDisklessLog(List<InitDisklessLogRequest> requests);

    List<DeleteRecordsResponse> deleteRecords(List<DeleteRecordsRequest> requests);

    void deleteTopics(Set<Uuid> topicIds);

    /**
     * Drain batches belonging to soft-deleted logs, mark newly empty files, and drop logs that have
     * no remaining batches.
     *
     * @param maxBatches maximum batches to delete this call, and the cap on empty
     *                   soft-deleted logs dropped this call; {@code 0} means unbounded
     * @return how much work this call did
     */
    PurgeDeletedLogsResponse purgeDeletedLogs(int maxBatches);

    List<EnforceRetentionResponse> enforceRetention(List<EnforceRetentionRequest> requests, int maxBatchesPerRequest);

    /**
     * Forward-only update of the cross-tier (remote) log start offset for the given partitions.
     * <p>
     * Called by the partition's classic leader whenever its remote retention advances the lowest
     * offset still readable from the remote + local tiers. The stored value never moves backwards,
     * so this operation is idempotent and safe under retries.
     *
     * @param requests the list of advance requests
     * @return list of responses, one per request, in the same order as the requests.
     */
    List<AdvanceCrossTierLogStartOffsetResponse> advanceCrossTierLogStartOffset(List<AdvanceCrossTierLogStartOffsetRequest> requests);

    /**
     * The raw cross-tier (remote) log start offset stored for a partition, or empty when it has not
     * been initialized yet ({@code remote_log_start_offset IS NULL}) or the partition is unknown.
     * <p>
     * Unlike {@code ListOffsets(EARLIEST)} this deliberately does NOT fall back to
     * {@code log_start_offset} (the diskless WAL prune frontier). That frontier can run ahead of the
     * true remote start, so a caller using it as a reclaim floor would delete still-live remote
     * segments. Returning empty lets {@code RemoteLogManager} defer its become-leader report and
     * remote expiration until the control plane initializes the value.
     *
     * @param topicIdPartition the partition to read
     * @return the stored remote log start offset, or empty when uninitialized/unknown
     */
    OptionalLong getCrossTierLogStart(TopicIdPartition topicIdPartition);

    /**
     * Files that are dereferenced and whose deletion grace period has passed, i.e. those the caller may
     * physically delete from object storage. Both bounds MUST be applied by the implementation: a caller
     * that filters afterwards has already paid for the rows it discards. No ordering is guaranteed.
     *
     * @param markedBefore only return files marked for deletion strictly before this instant
     * @param limit        maximum number of files to return; {@code 0} means unbounded
     */
    List<FileToDelete> getFilesToDelete(Instant markedBefore, int limit);

    void deleteFiles(DeleteFilesRequest request);

    List<ListOffsetsResponse> listOffsets(List<ListOffsetsRequest> requests);

    static ControlPlane create(final InklessConfig config, final Time time) {
        final Class<ControlPlane> controlPlaneClass = config.controlPlaneClass();
        final ControlPlane result;
        try {
            final Constructor<ControlPlane> ctor = controlPlaneClass.getConstructor(Time.class);
            result = ctor.newInstance(time);
        } catch (final NoSuchMethodException | InstantiationException | IllegalAccessException |
                       InvocationTargetException e) {
            throw new RuntimeException(e);
        }
        // configure() may have opened connection pools or registered metrics before failing partway
        // through, such as when an earlier pool opens but a later one can't reach its host. Close
        // what it built so a caller that only sees this exception isn't left holding a leak on top of
        // it, and so the next retry doesn't pile a fresh leak onto this one.
        try {
            result.configure(config.controlPlaneConfig());
        } catch (final RuntimeException e) {
            try {
                result.close();
            } catch (final Exception closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
        return result;
    }

    boolean isSafeToDeleteFile(String objectKeyPath);

    /**
     * Checks whether {@link #commitFile} is failing fast because the database behind it stopped
     * answering.
     *
     * <p>A caller that uploads an object before committing it checks this first. While it returns
     * true, an upload can only end in a failed commit, and the caller can't always delete the
     * object afterwards.
     *
     * @return True if commits fail without reaching the database; false otherwise.
     */
    default boolean isCommitCircuitOpen() {
        return false;
    }

    // used for testing purposes only
    List<GetLogInfoResponse> getLogInfo(List<GetLogInfoRequest> requests);

    List<GetProducerStateResponse> getProducerState(List<GetProducerStateRequest> requests);

    List<PruneDisklessLogsResponse> pruneDisklessLogs(
        List<PruneDisklessLogsRequest> pruneDisklessLogsRequests,
        int maxBatchesPerRequest
    );
}
