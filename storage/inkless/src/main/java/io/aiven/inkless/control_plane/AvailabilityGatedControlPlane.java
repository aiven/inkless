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
package io.aiven.inkless.control_plane;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.Time;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

import io.aiven.inkless.common.ObjectFormat;
import io.aiven.inkless.config.InklessConfig;

/**
 * Fails every control-plane call immediately while no control plane is ready, instead of waiting
 * for a connection to time out.
 *
 * <p>Every method forwards to whatever delegate {@link ControlPlaneDelegateReconciler} currently
 * has ready, and raises {@link ControlPlaneUnavailableException} when it has none. The one
 * exception is {@link #isCommitCircuitOpen()}, a status check that reports false instead. That is
 * the whole of this class. The reconciler builds the delegate, replaces it after a reconfiguration,
 * closes the old one, and decides whether the control plane counts as available. Read its documentation for how that works and what the states mean.
 *
 * <p>Most callers can skip a pre-check of their own and just try the call, catching
 * {@link ControlPlaneUnavailableException}. Keep a caller-side pre-check only where getting to this
 * gate is itself the expensive part, such as before buffering a produce
 * request and uploading it to object storage.
 */
public class AvailabilityGatedControlPlane implements ControlPlane {
    private final ControlPlaneDelegateReconciler reconciler;

    public AvailabilityGatedControlPlane(final Supplier<InklessConfig> configSupplier,
                                         final Function<InklessConfig, ControlPlane> delegateFactory,
                                         final Time time) {
        this.reconciler = new ControlPlaneDelegateReconciler(configSupplier, delegateFactory, time);
    }

    public ControlPlaneAvailability availability() {
        return reconciler.availability();
    }

    /**
     * Starts building the delegate and returns a future that completes when that first attempt
     * finishes.
     *
     * <p>Call this during startup, and wait for the future before serving requests. Building
     * happens on the reconciler's thread either way; waiting keeps the node from reporting itself
     * started while the very first attempt is still running. A broker waits before it asks to be
     * unfenced, so clients go to other brokers until this one can serve diskless requests. A
     * dedicated controller waits after its acceptors start, because it must answer Raft Vote
     * requests before its initial metadata image can be published. Diskless topic creation that
     * reaches the controller before the build settles fails, and the client's retry completes it.
     *
     * <p>The future completes as soon as the attempt settles, even if it didn't produce a usable
     * delegate. An unconfigured or unreachable control plane doesn't hold up startup. It has no
     * timeout of its own: the delegate's own timeouts bound the build, including a schema migration
     * that runs up to {@code migration.timeout.ms}.
     *
     * @see ControlPlaneDelegateReconciler#firstBuildFuture()
     */
    public CompletableFuture<Void> start() {
        reconciler.start();
        return reconciler.firstBuildFuture();
    }

    /**
     * Retires the current delegate so a new one is built from the current configuration, and marks
     * the availability {@link ControlPlaneAvailability.State#UNKNOWN}.
     *
     * @see ControlPlaneDelegateReconciler#invalidate()
     */
    public void invalidate() {
        reconciler.invalidate();
    }

    /**
     * Retires the current delegate and marks the availability
     * {@link ControlPlaneAvailability.State#UNAVAILABLE} immediately.
     *
     * @see ControlPlaneDelegateReconciler#takeOutOfService(ControlPlaneAvailability.UnavailableReason)
     */
    public void takeOutOfService(final ControlPlaneAvailability.UnavailableReason reason) {
        reconciler.takeOutOfService(reason);
    }

    private ControlPlane delegate() {
        return reconciler.current();
    }

    @Override
    public void configure(final Map<String, ?> configs) {
        // The delegateFactory already produces a fully configured delegate, so there is nothing to do here.
    }

    @Override
    public void close() throws IOException {
        reconciler.close();
    }

    @Override
    public List<CommitBatchResponse> commitFile(final String objectKey,
                                                final ObjectFormat format,
                                                final int uploaderBrokerId,
                                                final long fileSize,
                                                final List<CommitBatchRequest> batches) {
        return delegate().commitFile(objectKey, format, uploaderBrokerId, fileSize, batches);
    }

    @Override
    public List<FindBatchResponse> findBatches(final List<FindBatchRequest> findBatchRequests,
                                               final int fetchMaxBytes,
                                               final int maxBatchesPerPartition) {
        return delegate().findBatches(findBatchRequests, fetchMaxBytes, maxBatchesPerPartition);
    }

    @Override
    public void createTopicAndPartitions(final Set<CreateTopicAndPartitionsRequest> requests) {
        delegate().createTopicAndPartitions(requests);
    }

    @Override
    public List<InitDisklessLogResponse> initDisklessLog(final List<InitDisklessLogRequest> requests) {
        return delegate().initDisklessLog(requests);
    }

    @Override
    public List<DeleteRecordsResponse> deleteRecords(final List<DeleteRecordsRequest> requests) {
        return delegate().deleteRecords(requests);
    }

    @Override
    public void deleteTopics(final Set<Uuid> topicIds) {
        delegate().deleteTopics(topicIds);
    }

    @Override
    public PurgeDeletedLogsResponse purgeDeletedLogs(final int maxBatches) {
        return delegate().purgeDeletedLogs(maxBatches);
    }

    @Override
    public List<EnforceRetentionResponse> enforceRetention(final List<EnforceRetentionRequest> requests,
                                                           final int maxBatchesPerRequest) {
        return delegate().enforceRetention(requests, maxBatchesPerRequest);
    }

    @Override
    public List<AdvanceCrossTierLogStartOffsetResponse> advanceCrossTierLogStartOffset(
        final List<AdvanceCrossTierLogStartOffsetRequest> requests) {
        return delegate().advanceCrossTierLogStartOffset(requests);
    }

    @Override
    public OptionalLong getCrossTierLogStart(final TopicIdPartition topicIdPartition) {
        return delegate().getCrossTierLogStart(topicIdPartition);
    }

    @Override
    public List<FileToDelete> getFilesToDelete(final Instant markedBefore, final int limit) {
        return delegate().getFilesToDelete(markedBefore, limit);
    }

    @Override
    public void deleteFiles(final DeleteFilesRequest request) {
        delegate().deleteFiles(request);
    }

    @Override
    public List<ListOffsetsResponse> listOffsets(final List<ListOffsetsRequest> requests) {
        return delegate().listOffsets(requests);
    }

    @Override
    public boolean isSafeToDeleteFile(final String objectKeyPath) {
        return delegate().isSafeToDeleteFile(objectKeyPath);
    }

    @Override
    public boolean isCommitCircuitOpen() {
        // With no delegate ready, the availability check already refuses produce requests. Asking
        // through current() here would count each produce request as a second gated call.
        final ControlPlane ready = reconciler.readyOrNull();
        return ready != null && ready.isCommitCircuitOpen();
    }

    @Override
    public List<GetLogInfoResponse> getLogInfo(final List<GetLogInfoRequest> requests) {
        return delegate().getLogInfo(requests);
    }

    @Override
    public List<GetProducerStateResponse> getProducerState(final List<GetProducerStateRequest> requests) {
        return delegate().getProducerState(requests);
    }

    @Override
    public List<PruneDisklessLogsResponse> pruneDisklessLogs(
        final List<PruneDisklessLogsRequest> pruneDisklessLogsRequests,
        final int maxBatchesPerRequest) {
        return delegate().pruneDisklessLogs(pruneDisklessLogsRequests, maxBatchesPerRequest);
    }
}
