/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kafka.controller;

import org.apache.kafka.clients.admin.AlterConfigOp.OpType;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.BrokerIdNotRegisteredException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicaAssignmentException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NoReassignmentInProgressException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnknownTopicIdException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.AlterDisklessSwitchRequestData;
import org.apache.kafka.common.message.AlterDisklessSwitchResponseData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignablePartition;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignableTopic;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData.ReassignablePartitionResponse;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData.ReassignableTopicResponse;
import org.apache.kafka.common.message.AlterPartitionRequestData;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.AlterPartitionResponseData;
import org.apache.kafka.common.message.AssignReplicasToDirsRequestData;
import org.apache.kafka.common.message.AssignReplicasToDirsResponseData;
import org.apache.kafka.common.message.BrokerHeartbeatRequestData;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreatePartitionsResponseData.CreatePartitionsTopicResult;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableReplicaAssignment;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopicCollection;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopicConfigCollection;
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.CreateTopicsResponseData.CreatableTopicResult;
import org.apache.kafka.common.message.ElectLeadersRequestData;
import org.apache.kafka.common.message.ElectLeadersRequestData.TopicPartitions;
import org.apache.kafka.common.message.ElectLeadersResponseData;
import org.apache.kafka.common.message.ElectLeadersResponseData.PartitionResult;
import org.apache.kafka.common.message.ElectLeadersResponseData.ReplicaElectionResult;
import org.apache.kafka.common.message.InitDisklessLogRequestData;
import org.apache.kafka.common.message.InitDisklessLogResponseData;
import org.apache.kafka.common.message.ListPartitionReassignmentsRequestData.ListPartitionReassignmentsTopics;
import org.apache.kafka.common.message.ListPartitionReassignmentsResponseData;
import org.apache.kafka.common.message.ListPartitionReassignmentsResponseData.OngoingPartitionReassignment;
import org.apache.kafka.common.message.ListPartitionReassignmentsResponseData.OngoingTopicReassignment;
import org.apache.kafka.common.message.SetClassicPrefixInRemoteStorageRequestData;
import org.apache.kafka.common.message.SetClassicPrefixInRemoteStorageResponseData;
import org.apache.kafka.common.metadata.BrokerRegistrationChangeRecord;
import org.apache.kafka.common.metadata.ClearElrRecord;
import org.apache.kafka.common.metadata.ConfigRecord;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.metadata.UnregisterBrokerRecord;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AlterPartitionRequest;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.metadata.BrokerHeartbeatReply;
import org.apache.kafka.metadata.BrokerRegistration;
import org.apache.kafka.metadata.BrokerRegistrationFencingChange;
import org.apache.kafka.metadata.BrokerRegistrationInControlledShutdownChange;
import org.apache.kafka.metadata.InitDisklessLogFields;
import org.apache.kafka.metadata.KafkaConfigSchema;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.Replicas;
import org.apache.kafka.metadata.placement.ClusterDescriber;
import org.apache.kafka.metadata.placement.PartitionAssignment;
import org.apache.kafka.metadata.placement.PlacementSpec;
import org.apache.kafka.metadata.placement.TopicAssignment;
import org.apache.kafka.metadata.placement.UsableBroker;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.server.mutable.BoundedList;
import org.apache.kafka.server.policy.CreateTopicPolicy;
import org.apache.kafka.timeline.SnapshotRegistry;
import org.apache.kafka.timeline.TimelineHashMap;
import org.apache.kafka.timeline.TimelineHashSet;

import org.slf4j.Logger;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.apache.kafka.clients.admin.AlterConfigOp.OpType.SET;
import static org.apache.kafka.common.config.ConfigResource.Type.TOPIC;
import static org.apache.kafka.common.config.TopicConfig.DISKLESS_ENABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG;
import static org.apache.kafka.common.internals.Topic.CLUSTER_METADATA_TOPIC_NAME;
import static org.apache.kafka.common.protocol.Errors.FENCED_LEADER_EPOCH;
import static org.apache.kafka.common.protocol.Errors.INELIGIBLE_REPLICA;
import static org.apache.kafka.common.protocol.Errors.INVALID_CONFIG;
import static org.apache.kafka.common.protocol.Errors.INVALID_REQUEST;
import static org.apache.kafka.common.protocol.Errors.INVALID_UPDATE_VERSION;
import static org.apache.kafka.common.protocol.Errors.NEW_LEADER_ELECTED;
import static org.apache.kafka.common.protocol.Errors.NONE;
import static org.apache.kafka.common.protocol.Errors.NOT_CONTROLLER;
import static org.apache.kafka.common.protocol.Errors.NO_REASSIGNMENT_IN_PROGRESS;
import static org.apache.kafka.common.protocol.Errors.RECORD_LIST_TOO_LARGE;
import static org.apache.kafka.common.protocol.Errors.TOPIC_AUTHORIZATION_FAILED;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_SERVER_ERROR;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_TOPIC_ID;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_TOPIC_OR_PARTITION;
import static org.apache.kafka.controller.PartitionReassignmentReplicas.isReassignmentInProgress;
import static org.apache.kafka.controller.QuorumController.MAX_RECORDS_PER_USER_OP;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER;
import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER_CHANGE;


/**
 * The ReplicationControlManager is the part of the controller which deals with topics
 * and partitions. It is responsible for managing the in-sync replica set and leader
 * of each partition, as well as administrative tasks like creating or deleting topics.
 */
public class ReplicationControlManager {
    static final int MAX_ELECTIONS_PER_IMBALANCE = 1_000;
    static final int MAX_PARTITIONS_PER_BATCH = 10_000;

    /**
     * Additional system topics that must not be created as diskless, beyond those
     * recognized by {@link Topic#isInternal(String)}.
     */
    private static final Set<String> ADDITIONAL_SYSTEM_TOPICS = Set.of(
        CLUSTER_METADATA_TOPIC_NAME,
        "__remote_log_metadata"
    );

    static class Builder {
        private SnapshotRegistry snapshotRegistry = null;
        private LogContext logContext = null;
        private short defaultReplicationFactor = (short) 3;
        private int defaultNumPartitions = 1;
        private boolean defaultDisklessEnable = false;
        private boolean isDisklessStorageSystemEnabled = false;
        private boolean isDisklessManagedReplicasEnabled = false;
        private boolean isDisklessRemoteStorageConsolidationEnabled = false;
        private boolean isDisklessAllowFromClassicEnabled = false;
        private boolean classicRemoteStorageForceEnabled = false;
        private List<String> classicRemoteStorageForceExcludeTopicRegexes = List.of();
        private boolean disklessForceEnabled = false;
        private List<String> disklessForceIncludeTopicRegexes = List.of();

        private int maxElectionsPerImbalance = MAX_ELECTIONS_PER_IMBALANCE;
        private ConfigurationControlManager configurationControl = null;
        private ClusterControlManager clusterControl = null;
        private Optional<CreateTopicPolicy> createTopicPolicy = Optional.empty();
        private FeatureControlManager featureControl = null;

        Builder setSnapshotRegistry(SnapshotRegistry snapshotRegistry) {
            this.snapshotRegistry = snapshotRegistry;
            return this;
        }

        Builder setLogContext(LogContext logContext) {
            this.logContext = logContext;
            return this;
        }

        Builder setDefaultReplicationFactor(short defaultReplicationFactor) {
            this.defaultReplicationFactor = defaultReplicationFactor;
            return this;
        }

        Builder setDefaultNumPartitions(int defaultNumPartitions) {
            this.defaultNumPartitions = defaultNumPartitions;
            return this;
        }

        public Builder setDefaultDisklessEnable(boolean defaultDisklessEnable) {
            this.defaultDisklessEnable = defaultDisklessEnable;
            return this;
        }

        public Builder setDisklessStorageSystemEnabled(boolean isDisklessStorageSystemEnabled) {
            this.isDisklessStorageSystemEnabled = isDisklessStorageSystemEnabled;
            return this;
        }

        public Builder setDisklessManagedReplicasEnabled(boolean isDisklessManagedReplicasEnabled) {
            this.isDisklessManagedReplicasEnabled = isDisklessManagedReplicasEnabled;
            return this;
        }

        public Builder setDisklessRemoteStorageConsolidationEnabled(boolean isDisklessRemoteStorageConsolidationEnabled) {
            this.isDisklessRemoteStorageConsolidationEnabled = isDisklessRemoteStorageConsolidationEnabled;
            return this;
        }

        public Builder setDisklessAllowFromClassicEnabled(boolean isDisklessAllowFromClassicEnabled) {
            this.isDisklessAllowFromClassicEnabled = isDisklessAllowFromClassicEnabled;
            return this;
        }

        public Builder setClassicRemoteStorageForceEnabled(boolean classicRemoteStorageForceEnabled) {
            this.classicRemoteStorageForceEnabled = classicRemoteStorageForceEnabled;
            return this;
        }

        public Builder setClassicRemoteStorageForceExcludeTopicRegexes(List<String> classicRemoteStorageForceExcludeTopicRegexes) {
            this.classicRemoteStorageForceExcludeTopicRegexes = classicRemoteStorageForceExcludeTopicRegexes;
            return this;
        }

        public Builder setDisklessForceEnabled(boolean disklessForceEnabled) {
            this.disklessForceEnabled = disklessForceEnabled;
            return this;
        }

        public Builder setDisklessForceIncludeTopicRegexes(List<String> disklessForceIncludeTopicRegexes) {
            this.disklessForceIncludeTopicRegexes = disklessForceIncludeTopicRegexes;
            return this;
        }

        Builder setMaxElectionsPerImbalance(int maxElectionsPerImbalance) {
            this.maxElectionsPerImbalance = maxElectionsPerImbalance;
            return this;
        }

        Builder setConfigurationControl(ConfigurationControlManager configurationControl) {
            this.configurationControl = configurationControl;
            return this;
        }

        Builder setClusterControl(ClusterControlManager clusterControl) {
            this.clusterControl = clusterControl;
            return this;
        }

        Builder setCreateTopicPolicy(Optional<CreateTopicPolicy> createTopicPolicy) {
            this.createTopicPolicy = createTopicPolicy;
            return this;
        }

        public Builder setFeatureControl(FeatureControlManager featureControl) {
            this.featureControl = featureControl;
            return this;
        }

        ReplicationControlManager build() {
            if (configurationControl == null) {
                throw new IllegalStateException("Configuration control must be set before building");
            } else if (clusterControl == null) {
                throw new IllegalStateException("Cluster control must be set before building");
            }
            if (logContext == null) logContext = new LogContext();
            if (snapshotRegistry == null) snapshotRegistry = configurationControl.snapshotRegistry();
            if (featureControl == null) {
                throw new IllegalStateException("FeatureControlManager must not be null");
            }
            return new ReplicationControlManager(snapshotRegistry,
                logContext,
                defaultReplicationFactor,
                defaultNumPartitions,
                defaultDisklessEnable,
                isDisklessStorageSystemEnabled,
                isDisklessManagedReplicasEnabled,
                isDisklessRemoteStorageConsolidationEnabled,
                isDisklessAllowFromClassicEnabled,
                classicRemoteStorageForceEnabled,
                classicRemoteStorageForceExcludeTopicRegexes,
                disklessForceEnabled,
                disklessForceIncludeTopicRegexes,
                maxElectionsPerImbalance,
                configurationControl,
                clusterControl,
                createTopicPolicy,
                featureControl);
        }
    }

    class KRaftClusterDescriber implements ClusterDescriber {
        @Override
        public Iterator<UsableBroker> usableBrokers() {
            return clusterControl.usableBrokers();
        }

        @Override
        public Uuid defaultDir(int brokerId) {
            if (featureControl.metadataVersionOrThrow().isDirectoryAssignmentSupported()) {
                return clusterControl.defaultDir(brokerId);
            } else {
                return DirectoryId.MIGRATING;
            }
        }
    }

    static class TopicControlInfo {
        private final String name;
        private final Uuid id;
        private final TimelineHashMap<Integer, PartitionRegistration> parts;

        TopicControlInfo(String name, SnapshotRegistry snapshotRegistry, Uuid id) {
            this.name = name;
            this.id = id;
            this.parts = new TimelineHashMap<>(snapshotRegistry, 0);
        }

        public String name() {
            return name;
        }

        public Uuid topicId() {
            return id;
        }

        public int numPartitions(long epoch) {
            return parts.size(epoch);
        }
    }

    /**
     * Translate a CreatableTopicConfigCollection to a map from string to string.
     */
    static Map<String, String> translateCreationConfigs(CreatableTopicConfigCollection collection) {
        HashMap<String, String> result = new HashMap<>();
        collection.forEach(config -> result.put(config.name(), config.value()));
        return Collections.unmodifiableMap(result);
    }

    private final SnapshotRegistry snapshotRegistry;
    private final Logger log;

    /**
     * The KIP-464 default replication factor that is used if a CreateTopics request does
     * not specify one.
     */
    private final short defaultReplicationFactor;

    /**
     * The KIP-464 default number of partitions that is used if a CreateTopics request does
     * not specify a number of partitions.
     */
    private final int defaultNumPartitions;

    /**
     * When true, enable diskless topics if a CreateTopics request does not specify a topic type.
     */
    private final boolean defaultDisklessEnable;

    /**
     * When true, the diskless storage system is enabled, allowing diskless topics to be created.
     */
    private final boolean isDisklessStorageSystemEnabled;

    /**
     * When true, diskless topics use remote storage consolidation; this is separate from
     * classic tiered storage behavior, which is controlled by {@code classicTopicRemoteStorageForcePolicy}.
     */
    private final boolean isDisklessRemoteStorageConsolidationEnabled;

    /**
     * When true, a classic topic may switch to diskless (classic-to-diskless switch is allowed).
     * The switch auto-enables remote.storage.enable=true so a switched topic always has remote
     * storage, independent of whether consolidation is enabled yet.
     */
    private final boolean isDisklessAllowFromClassicEnabled;
    private final CreateTopicConfigInterceptors createTopicConfigInterceptors;

    /**
     * When true, diskless topics use managed replicas with user-defined RF
     * (or {@code default.replication.factor} when RF=-1).
     * When false, diskless topics use legacy RF=1 behavior.
     */
    private final boolean isDisklessManagedReplicasEnabled;

    /**
     * Maximum number of leader elections to perform during one partition leader balancing operation.
     */
    private final int maxElectionsPerImbalance;

    /**
     * A reference to the controller's configuration control manager.
     */
    private final ConfigurationControlManager configurationControl;

    /**
     * A reference to the controller's cluster control manager.
     */
    private final ClusterControlManager clusterControl;

    /**
     * The policy to use to validate that topic assignments are valid, if one is present.
     */
    private final Optional<CreateTopicPolicy> createTopicPolicy;

    /**
     * The feature control manager.
     */
    private final FeatureControlManager featureControl;

    /**
     * Maps topic names to topic UUIDs.
     */
    private final TimelineHashMap<String, Uuid> topicsByName;

    /**
     * We try to prevent topics from being created if their names would collide with
     * existing topics when periods in the topic name are replaced with underscores.
     * The reason for this is that some per-topic metrics do replace periods with
     * underscores, and would therefore be ambiguous otherwise.
     *
     * This map is from normalized topic name to a set of topic names. So if we had two
     * topics named foo.bar and foo_bar this map would contain
     * a mapping from foo_bar to a set containing foo.bar and foo_bar.
     *
     * Since we reject topic creations that would collide, under normal conditions the
     * sets in this map should only have a size of 1. However, if the cluster was
     * upgraded from a version prior to KAFKA-13743, it may be possible to have more
     * values here, since colliding topic names will be "grandfathered in."
     */
    private final TimelineHashMap<String, TimelineHashSet<String>> topicsWithCollisionChars;

    /**
     * Maps topic UUIDs to structures containing topic information, including partitions.
     */
    private final TimelineHashMap<Uuid, TopicControlInfo> topics;

    /**
     * A map of broker IDs to the partitions that the broker is in the ISR for.
     */
    private final BrokersToIsrs brokersToIsrs;

    /**
     * A map of broker IDs to the partitions that the broker is in the ELR for.
     * Note that, a broker should not be in both brokersToIsrs and brokersToElrs.
     */
    private final BrokersToElrs brokersToElrs;

    /**
     * A map from topic IDs to the partitions in the topic which are reassigning.
     */
    private final TimelineHashMap<Uuid, int[]> reassigningTopics;

    /**
     * The set of topic partitions for which the leader is not the preferred leader.
     */
    private final TimelineHashSet<TopicIdPartition> imbalancedPartitions;

    /**
     * A map from registered directory IDs to the partitions that are stored in that directory.
     */
    private final TimelineHashMap<Uuid, TimelineHashSet<TopicIdPartition>> directoriesToPartitions;

    /**
     * A ClusterDescriber which supplies cluster information to our ReplicaPlacer.
     */
    final KRaftClusterDescriber clusterDescriber = new KRaftClusterDescriber();

    private ReplicationControlManager(
        SnapshotRegistry snapshotRegistry,
        LogContext logContext,
        short defaultReplicationFactor,
        int defaultNumPartitions,
        boolean defaultDisklessEnable,
        boolean isDisklessStorageSystemEnabled,
        boolean isDisklessManagedReplicasEnabled,
        boolean isDisklessRemoteStorageConsolidationEnabled,
        boolean isDisklessAllowFromClassicEnabled,
        boolean classicRemoteStorageForceEnabled,
        List<String> classicRemoteStorageForceExcludeTopicRegexes,
        boolean disklessForceEnabled,
        List<String> disklessForceIncludeTopicRegexes,
        int maxElectionsPerImbalance,
        ConfigurationControlManager configurationControl,
        ClusterControlManager clusterControl,
        Optional<CreateTopicPolicy> createTopicPolicy,
        FeatureControlManager featureControl
    ) {
        this.snapshotRegistry = snapshotRegistry;
        this.log = logContext.logger(ReplicationControlManager.class);
        this.defaultReplicationFactor = defaultReplicationFactor;
        this.defaultNumPartitions = defaultNumPartitions;
        this.defaultDisklessEnable = defaultDisklessEnable;
        this.isDisklessStorageSystemEnabled = isDisklessStorageSystemEnabled;
        this.isDisklessManagedReplicasEnabled = isDisklessManagedReplicasEnabled;
        this.isDisklessRemoteStorageConsolidationEnabled = isDisklessRemoteStorageConsolidationEnabled;
        this.isDisklessAllowFromClassicEnabled = isDisklessAllowFromClassicEnabled;
        this.createTopicConfigInterceptors = CreateTopicConfigInterceptors.create(
            classicRemoteStorageForceEnabled,
            classicRemoteStorageForceExcludeTopicRegexes,
            defaultDisklessEnable,
            isDisklessStorageSystemEnabled,
            disklessForceEnabled,
            disklessForceIncludeTopicRegexes
        );
        this.maxElectionsPerImbalance = maxElectionsPerImbalance;
        this.configurationControl = configurationControl;
        this.createTopicPolicy = createTopicPolicy;
        this.featureControl = featureControl;
        this.clusterControl = clusterControl;
        this.topicsByName = new TimelineHashMap<>(snapshotRegistry, 0);
        this.topicsWithCollisionChars = new TimelineHashMap<>(snapshotRegistry, 0);
        this.topics = new TimelineHashMap<>(snapshotRegistry, 0);
        this.brokersToIsrs = new BrokersToIsrs(snapshotRegistry);
        this.brokersToElrs = new BrokersToElrs(snapshotRegistry);
        this.reassigningTopics = new TimelineHashMap<>(snapshotRegistry, 0);
        this.imbalancedPartitions = new TimelineHashSet<>(snapshotRegistry, 0);
        this.directoriesToPartitions = new TimelineHashMap<>(snapshotRegistry, 0);
    }

    public void replay(TopicRecord record) {
        Uuid existingUuid = topicsByName.put(record.name(), record.topicId());
        if (existingUuid != null) {
            // We don't currently support sending a second TopicRecord for the same topic name...
            // unless, of course, there is a RemoveTopicRecord in between.
            if (existingUuid.equals(record.topicId())) {
                throw new RuntimeException("Found duplicate TopicRecord for " + record.name() +
                        " with topic ID " + record.topicId());
            } else {
                throw new RuntimeException("Found duplicate TopicRecord for " + record.name() +
                        " with a different ID than before. Previous ID was " + existingUuid +
                        " and new ID is " + record.topicId());
            }
        }
        if (Topic.hasCollisionChars(record.name())) {
            String normalizedName = Topic.unifyCollisionChars(record.name());
            TimelineHashSet<String> topicNames = topicsWithCollisionChars.get(normalizedName);
            if (topicNames == null) {
                topicNames = new TimelineHashSet<>(snapshotRegistry, 1);
                topicsWithCollisionChars.put(normalizedName, topicNames);
            }
            topicNames.add(record.name());
        }
        topics.put(record.topicId(),
            new TopicControlInfo(record.name(), snapshotRegistry, record.topicId()));
        log.info("Replayed TopicRecord for topic {} with topic ID {}.", record.name(), record.topicId());
    }

    public void replay(PartitionRecord record) {
        TopicControlInfo topicInfo = topics.get(record.topicId());
        if (topicInfo == null) {
            throw new RuntimeException("Tried to create partition " + record.topicId() +
                ":" + record.partitionId() + ", but no topic with that ID was found.");
        }
        PartitionRegistration newPartInfo = new PartitionRegistration(record);
        PartitionRegistration prevPartInfo = topicInfo.parts.get(record.partitionId());
        String description = topicInfo.name + "-" + record.partitionId() +
            " with topic ID " + record.topicId();
        if (prevPartInfo == null) {
            log.info("Replayed PartitionRecord for new partition {} and {}.", description,
                    newPartInfo);
            topicInfo.parts.put(record.partitionId(), newPartInfo);
            updatePartitionInfo(record.topicId(), record.partitionId(), null, newPartInfo);
            updatePartitionDirectories(record.topicId(), record.partitionId(), null, newPartInfo.directories);
            updateReassigningTopicsIfNeeded(record.topicId(), record.partitionId(),
                    false,  isReassignmentInProgress(newPartInfo));
        } else if (!newPartInfo.equals(prevPartInfo)) {
            log.info("Replayed PartitionRecord for existing partition {} and {}.", description,
                    newPartInfo);
            newPartInfo.maybeLogPartitionChange(log, description, prevPartInfo);
            topicInfo.parts.put(record.partitionId(), newPartInfo);
            updatePartitionInfo(record.topicId(), record.partitionId(), prevPartInfo, newPartInfo);
            updatePartitionDirectories(record.topicId(), record.partitionId(), prevPartInfo.directories, newPartInfo.directories);
            updateReassigningTopicsIfNeeded(record.topicId(), record.partitionId(),
                    isReassignmentInProgress(prevPartInfo), isReassignmentInProgress(newPartInfo));
        }

        if (shouldTrackPreferredLeader(topicInfo.name)) {
            if (newPartInfo.hasPreferredLeader()) {
                imbalancedPartitions.remove(new TopicIdPartition(record.topicId(), record.partitionId()));
            } else {
                imbalancedPartitions.add(new TopicIdPartition(record.topicId(), record.partitionId()));
            }
        }
    }

    private void updateReassigningTopicsIfNeeded(Uuid topicId, int partitionId,
                                                 boolean wasReassigning, boolean isReassigning) {
        if (!wasReassigning) {
            if (isReassigning) {
                int[] prevReassigningParts = reassigningTopics.getOrDefault(topicId, Replicas.NONE);
                reassigningTopics.put(topicId, Replicas.copyWith(prevReassigningParts, partitionId));
            }
        } else if (!isReassigning) {
            int[] prevReassigningParts = reassigningTopics.getOrDefault(topicId, Replicas.NONE);
            int[] newReassigningParts = Replicas.copyWithout(prevReassigningParts, partitionId);
            if (newReassigningParts.length == 0) {
                reassigningTopics.remove(topicId);
            } else {
                reassigningTopics.put(topicId, newReassigningParts);
            }
        }
    }

    public void replay(PartitionChangeRecord record) {
        TopicControlInfo topicInfo = topics.get(record.topicId());
        if (topicInfo == null) {
            throw new RuntimeException("Tried to create partition " + record.topicId() +
                ":" + record.partitionId() + ", but no topic with that ID was found.");
        }
        PartitionRegistration prevPartitionInfo = topicInfo.parts.get(record.partitionId());
        if (prevPartitionInfo == null) {
            throw new RuntimeException("Tried to create partition " + record.topicId() +
                ":" + record.partitionId() + ", but no partition with that id was found.");
        }
        PartitionRegistration newPartitionInfo = prevPartitionInfo.merge(record);
        updateReassigningTopicsIfNeeded(record.topicId(), record.partitionId(),
                isReassignmentInProgress(prevPartitionInfo), isReassignmentInProgress(newPartitionInfo));
        topicInfo.parts.put(record.partitionId(), newPartitionInfo);
        updatePartitionInfo(record.topicId(), record.partitionId(), prevPartitionInfo, newPartitionInfo);
        updatePartitionDirectories(record.topicId(), record.partitionId(), prevPartitionInfo.directories, newPartitionInfo.directories);
        String topicPart = topicInfo.name + "-" + record.partitionId() + " with topic ID " +
            record.topicId();
        newPartitionInfo.maybeLogPartitionChange(log, topicPart, prevPartitionInfo);

        if (shouldTrackPreferredLeader(topicInfo.name)) {
            if (newPartitionInfo.hasPreferredLeader()) {
                imbalancedPartitions.remove(new TopicIdPartition(record.topicId(), record.partitionId()));
            } else {
                imbalancedPartitions.add(new TopicIdPartition(record.topicId(), record.partitionId()));
            }
        }

        if (record.removingReplicas() != null || record.addingReplicas() != null) {
            log.info("Replayed partition assignment change {} for topic {}. " +
                    "(isr: {} -> {}, replicaSet: {} -> {}, partitionEpoch: {}, leaderEpoch: {})",
                record, topicInfo.name, prevPartitionInfo.isr, newPartitionInfo.isr, prevPartitionInfo.replicas,
                newPartitionInfo.replicas, newPartitionInfo.partitionEpoch, newPartitionInfo.leaderEpoch);
        } else if (log.isDebugEnabled()) {
            log.debug("Replayed partition change {} for topic {}. " +
                    "(isr: {} -> {}, replicaSet: {} -> {}, partitionEpoch: {}, leaderEpoch: {})",
                record, topicInfo.name, prevPartitionInfo.isr, newPartitionInfo.isr, prevPartitionInfo.replicas,
                newPartitionInfo.replicas, newPartitionInfo.partitionEpoch, newPartitionInfo.leaderEpoch);
        }
    }

    public void replay(RemoveTopicRecord record) {
        // Remove this topic from the topics map and the topicsByName map.
        TopicControlInfo topic = topics.remove(record.topicId());
        if (topic == null) {
            throw new UnknownTopicIdException("Can't find topic with ID " + record.topicId() +
                " to remove.");
        }
        topicsByName.remove(topic.name);
        if (Topic.hasCollisionChars(topic.name)) {
            String normalizedName = Topic.unifyCollisionChars(topic.name);
            TimelineHashSet<String> colliding = topicsWithCollisionChars.get(normalizedName);
            if (colliding != null) {
                colliding.remove(topic.name);
                if (colliding.isEmpty()) {
                    topicsWithCollisionChars.remove(normalizedName);
                }
            }
        }
        reassigningTopics.remove(record.topicId());

        // Delete the configurations associated with this topic.
        configurationControl.deleteTopicConfigs(topic.name);

        for (Map.Entry<Integer, PartitionRegistration> entry : topic.parts.entrySet()) {
            int partitionId = entry.getKey();
            PartitionRegistration partition = entry.getValue();

            // Remove the entries for this topic in brokersToIsrs.
            for (int i = 0; i < partition.isr.length; i++) {
                brokersToIsrs.removeTopicEntryForBroker(topic.id, partition.isr[i]);
                updatePartitionDirectories(topic.id, partitionId, partition.directories, null);
            }

            for (int elrMember : partition.elr) {
                brokersToElrs.removeTopicEntryForBroker(topic.id, elrMember);
            }

            imbalancedPartitions.remove(new TopicIdPartition(record.topicId(), partitionId));
        }
        brokersToIsrs.removeTopicEntryForBroker(topic.id, NO_LEADER);

        log.info("Replayed RemoveTopicRecord for topic {} with ID {}.", topic.name, record.topicId());
    }

    public void replay(ClearElrRecord record) {
        if (record.topicName().isEmpty()) {
            replayClearAllElrs();
        } else {
            replayClearTopicElrs(record.topicName());
        }

    }

    void replayClearAllElrs() {
        long numRemoved = 0;
        for (TopicControlInfo topic : topics.values()) {
            numRemoved += removeTopicElrs(topic);
        }
        log.info("Removed ELRs from {} partitions in all topics.", numRemoved);
    }

    void replayClearTopicElrs(String topicName) {
        Uuid topicId = topicsByName.get(topicName);
        if (topicId == null) {
            throw new RuntimeException("Unable to find a topic named " + topicName +
                    " in order to clear its ELRs.");
        }
        TopicControlInfo topic = topics.get(topicId);
        if (topic == null) {
            throw new RuntimeException("Unable to find a topic with ID " + topicId +
                    " in order to clear its ELRs.");
        }
        int numRemoved = removeTopicElrs(topic);
        log.info("Removed ELRs from {} partitions of topic {}.", numRemoved, topicName);
    }

    int removeTopicElrs(TopicControlInfo topic) {
        int numRemoved = 0;
        List<Integer> partitionIds = new ArrayList<>(topic.parts.keySet());
        for (int partitionId : partitionIds) {
            PartitionRegistration partition = topic.parts.get(partitionId);
            if (partition.elr.length != 0 || partition.lastKnownElr.length != 0) {
                topic.parts.put(partitionId, partition.merge(
                    new PartitionChangeRecord().
                        setPartitionId(partitionId).
                        setTopicId(topic.id).
                        setEligibleLeaderReplicas(List.of()).
                        setLastKnownElr(List.of())));
                numRemoved++;
            }
        }
        return numRemoved;
    }

    ControllerResult<CreateTopicsResponseData> createTopics(
        ControllerRequestContext context,
        CreateTopicsRequestData request,
        Set<String> describable,
        boolean forwarded
    ) {
        Map<String, ApiError> topicErrors = new HashMap<>();
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);

        validateTotalNumberOfPartitions(request, defaultNumPartitions);

        // Check the topic names.
        validateNewTopicNames(topicErrors, request.topics(), topicsWithCollisionChars);

        // Identify topics that already exist and mark them with the appropriate error
        request.topics().stream().filter(creatableTopic -> topicsByName.containsKey(creatableTopic.name()))
                .forEach(t -> topicErrors.put(t.name(), new ApiError(Errors.TOPIC_ALREADY_EXISTS,
                    "Topic '" + t.name() + "' already exists.")));

        // Verify that the configurations for the new topics are OK, and figure out what
        // configurations should be created.
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges =
            computeConfigChanges(topicErrors, request.topics());

        // Try to create whatever topics are needed.
        Map<String, CreatableTopicResult> successes = new HashMap<>();
        for (CreatableTopic topic : request.topics()) {
            if (topicErrors.containsKey(topic.name())) continue;
            // Figure out what ConfigRecords should be created, if any.
            ConfigResource configResource = new ConfigResource(TOPIC, topic.name());
            Map<String, Entry<OpType, String>> keyToOps = configChanges.get(configResource);
            // Apply CREATE_TOPICS config interceptors (e.g. remote storage force)
            final Map<String, String> requestConfigs = new HashMap<>(translateCreationConfigs(topic.configs()));
            if (keyToOps == null) {
                keyToOps = new HashMap<>();
            } else {
                keyToOps = new HashMap<>(keyToOps);
            }
            try {
                createTopicConfigInterceptors.intercept(
                    topic.name(),
                    requestConfigs,
                    keyToOps
                );
            } catch (ApiException e) {
                topicErrors.put(topic.name(), ApiError.fromThrowable(e));
                continue;
            }
            maybeAddRemoteStorageEnableForConsolidation(topic.name(), keyToOps);
            if (keyToOps.isEmpty()) {
                keyToOps = null;
            }
            List<ApiMessageAndVersion> configRecords;
            if (keyToOps != null) {
                ControllerResult<ApiError> configResult =
                    configurationControl.incrementalAlterConfig(configResource, keyToOps, true, forwarded);
                if (configResult.response().isFailure()) {
                    topicErrors.put(topic.name(), configResult.response());
                    continue;
                } else {
                    configRecords = configResult.records();
                }
            } else {
                configRecords = List.of();
            }
            ApiError error;
            try {
                error = createTopic(context, topic, records, successes, configRecords, describable.contains(topic.name()));
            } catch (ApiException e) {
                error = ApiError.fromThrowable(e);
            }
            if (error.isFailure()) {
                topicErrors.put(topic.name(), error);
            }
        }

        // Create responses for all topics.
        CreateTopicsResponseData data = new CreateTopicsResponseData();
        StringBuilder resultsBuilder = new StringBuilder();
        String resultsPrefix = "";
        for (CreatableTopic topic : request.topics()) {
            ApiError error = topicErrors.get(topic.name());
            if (error != null) {
                data.topics().add(new CreatableTopicResult().
                    setName(topic.name()).
                    setErrorCode(error.error().code()).
                    setErrorMessage(error.message()));
                resultsBuilder.append(resultsPrefix).append(topic).append(": ").
                    append(error.error()).append(" (").append(error.message()).append(")");
                resultsPrefix = ", ";
                continue;
            }
            CreatableTopicResult result = successes.get(topic.name());
            data.topics().add(result);
            resultsBuilder.append(resultsPrefix).append(topic).append(": ").
                append("SUCCESS");
            resultsPrefix = ", ";
        }
        if (request.validateOnly()) {
            log.info("Validate-only CreateTopics result(s): {}", resultsBuilder);
            return ControllerResult.atomicOf(List.of(), data);
        } else {
            log.info("CreateTopics result(s): {}", resultsBuilder);
            return ControllerResult.atomicOf(records, data);
        }
    }

    private ApiError createTopic(ControllerRequestContext context,
                                 CreatableTopic topic,
                                 List<ApiMessageAndVersion> records,
                                 Map<String, CreatableTopicResult> successes,
                                 List<ApiMessageAndVersion> configRecords,
                                 boolean authorizedToReturnConfigs) {
        final Map<String, String> creationConfigs = new HashMap<>(translateCreationConfigs(topic.configs()));
        // Re-apply CREATE_TOPICS config interceptors on this creation configs view for validations and to include forced configs in the response payload.
        createTopicConfigInterceptors.intercept(topic.name(), creationConfigs);
        // Include remote.storage.enable=true in creationConfigs for diskless topics.
        // This affects the CreateTopicsResponse effective-config view and topic policy checks.
        // The persisted ConfigRecord comes from maybeAddRemoteStorageEnableForConsolidation().
        // Exclude system topics — they are never diskless regardless of defaultDisklessEnable.
        final boolean disklessEnabledOnCreation = disklessEnabledOnTopicCreation(creationConfigs);
        if (disklessEnabledOnCreation &&
                isDisklessRemoteStorageConsolidationEnabled &&
                !isSystemTopic(topic.name())) {
            creationConfigs.putIfAbsent(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true");
        }
        Map<Integer, PartitionRegistration> newParts = new HashMap<>();

        String disklessEnableConfigValue = creationConfigs.get(DISKLESS_ENABLE_CONFIG);
        final boolean isDisklessEnableConfigDefined = disklessEnableConfigValue != null;
        boolean disklessConfigEnabled = defaultDisklessEnable;
        if (isDisklessEnableConfigDefined) {
            disklessConfigEnabled = Boolean.parseBoolean(disklessEnableConfigValue);
        }
        // Reject system topic creation request where diskless is explicitly enabled
        if (isSystemTopic(topic.name()) && isDisklessEnableConfigDefined && disklessConfigEnabled) {
            return new ApiError(INVALID_REQUEST,
                "System topics cannot be diskless topics.");
        }

        final boolean disklessEnabled = disklessConfigEnabled && !isSystemTopic(topic.name());
        if (disklessEnabled) {
            if (!isDisklessStorageSystemEnabled) {
                return new ApiError(INVALID_REQUEST,
                    "Cannot create diskless topics " +
                        "when the diskless storage system is disabled. " +
                        "Please enable the diskless storage system to create diskless topics.");
            }
            // Diskless RF validation:
            // When managed replicas enabled: any valid RF accepted (standard Kafka validation applies later).
            // When managed replicas disabled (legacy): only RF=1 or RF=-1 (resolves to 1).
            if (!isDisklessManagedReplicasEnabled && Math.abs(topic.replicationFactor()) != 1) {
                return new ApiError(Errors.INVALID_REPLICATION_FACTOR,
                    "Replication factor for diskless topics must be 1 or -1 when managed replicas are disabled.");
            }
            // Reject diskless topic creation with remote.storage.enable explicitly set to false.
            // Undefined (absent) is fine — maybeAddRemoteStorageEnableForConsolidation() auto-enables it.
            // Invalid boolean formats (e.g. "foo") are handled by ConfigurationControlManager's
            // config validation pipeline, not here.
            if (isDisklessRemoteStorageConsolidationEnabled &&
                    "false".equalsIgnoreCase(creationConfigs.get(REMOTE_LOG_STORAGE_ENABLE_CONFIG))) {
                return new ApiError(Errors.INVALID_CONFIG,
                    "Diskless topics must have remote storage enabled. "
                        + "Cannot set remote.storage.enable=false when diskless is enabled.");
            }
            // LogConfig validation runs on the request map, before this method applies
            // log.diskless.enable. A create that only sets remote.log.copy.disable=true would
            // otherwise be persisted as a consolidating topic.
            if (isDisklessRemoteStorageConsolidationEnabled &&
                    "true".equalsIgnoreCase(creationConfigs.get(REMOTE_LOG_COPY_DISABLE_CONFIG))) {
                return new ApiError(Errors.INVALID_CONFIG,
                    "Consolidating diskless topics require `remote.log.copy.disable=false` "
                        + "because WAL pruning requires remote copies.");
            }
        }

        if (!topic.assignments().isEmpty()) {
            if (topic.replicationFactor() != -1) {
                return new ApiError(INVALID_REQUEST,
                    "A manual partition assignment was specified, but replication " +
                    "factor was not set to -1.");
            }
            if (topic.numPartitions() != -1) {
                return new ApiError(INVALID_REQUEST,
                    "A manual partition assignment was specified, but numPartitions " +
                        "was not set to -1.");
            }
            if (disklessEnabled && !isDisklessManagedReplicasEnabled) {
                return new ApiError(INVALID_REQUEST,
                    "A manual partition assignment cannot be specified for diskless topics.");
            }
            OptionalInt replicationFactor = OptionalInt.empty();
            for (CreatableReplicaAssignment assignment : topic.assignments()) {
                if (newParts.containsKey(assignment.partitionIndex())) {
                    return new ApiError(Errors.INVALID_REPLICA_ASSIGNMENT,
                        "Found multiple manual partition assignments for partition " +
                            assignment.partitionIndex());
                }
                PartitionAssignment partitionAssignment = new PartitionAssignment(assignment.brokerIds(), clusterDescriber);
                validateManualPartitionAssignment(partitionAssignment, replicationFactor);
                replicationFactor = OptionalInt.of(assignment.brokerIds().size());
                // At least one active broker is required for initial leader election,
                // even for diskless (data is in object storage, but clients need a leader to connect to).
                if (assignment.brokerIds().stream().noneMatch(clusterControl::isActive)) {
                    return new ApiError(Errors.INVALID_REPLICA_ASSIGNMENT,
                        "All brokers specified in the manual partition assignment for " +
                        "partition " + assignment.partitionIndex() + " are fenced or in controlled shutdown.");
                }
                // For diskless: ISR = all replicas (data in object storage, fencing doesn't affect availability).
                // Active replicas first so buildPartitionRegistration picks an active leader via isr.get(0).
                // For classic: ISR = active replicas only.
                List<Integer> isr = disklessEnabled
                    ? assignment.brokerIds().stream().sorted(activeFirstComparator()).toList()
                    : assignment.brokerIds().stream().filter(clusterControl::isActive).toList();
                newParts.put(
                    assignment.partitionIndex(),
                    buildPartitionRegistration(partitionAssignment, isr)
                );
            }
            for (int i = 0; i < newParts.size(); i++) {
                if (!newParts.containsKey(i)) {
                    return new ApiError(Errors.INVALID_REPLICA_ASSIGNMENT,
                            "partitions should be a consecutive 0-based integer sequence");
                }
            }
            ApiError error = maybeCheckCreateTopicPolicy(() -> {
                Map<Integer, List<Integer>> assignments = new HashMap<>();
                newParts.forEach((key, value) -> assignments.put(key, Replicas.toList(value.replicas)));
                return new CreateTopicPolicy.RequestMetadata(
                    topic.name(), null, null, assignments, creationConfigs);
            });
            if (error.isFailure()) return error;
        } else if (topic.replicationFactor() < -1 || topic.replicationFactor() == 0) {
            return new ApiError(Errors.INVALID_REPLICATION_FACTOR,
                "Replication factor must be larger than 0, or -1 to use the default value.");
        } else if (topic.numPartitions() < -1 || topic.numPartitions() == 0) {
            return new ApiError(Errors.INVALID_PARTITIONS,
                "Number of partitions was set to an invalid non-positive value.");
        } else {
            int numPartitions = topic.numPartitions() == -1 ?
                defaultNumPartitions : topic.numPartitions();
            short classicReplicationFactor = topic.replicationFactor() == -1 ? defaultReplicationFactor : topic.replicationFactor();
            // For managed diskless: use same resolution as classic (RF=-1 → defaultReplicationFactor, else user value).
            // For unmanaged diskless (legacy): always RF=1.
            short disklessReplicationFactor = isDisklessManagedReplicasEnabled ? classicReplicationFactor : 1;
            short replicationFactor = disklessEnabled ? disklessReplicationFactor : classicReplicationFactor;
            try {
                TopicAssignment topicAssignment;
                Predicate<Integer> brokerFilter;
                // Diskless managed-replicas uses standard rack-aware assignment
                // with user-defined RF (or defaultReplicationFactor if RF=-1)
                if (!disklessEnabled || isDisklessManagedReplicasEnabled) {
                    topicAssignment = clusterControl.replicaPlacer().place(new PlacementSpec(
                        0,
                        numPartitions,
                        replicationFactor
                    ), clusterDescriber);
                    // For diskless (managed or not): ISR = all replicas regardless of fenced state.
                    // Data lives in object storage, so broker fencing doesn't affect availability.
                    brokerFilter = disklessEnabled ? x -> true : clusterControl::isActive;
                } else {
                    topicAssignment = createDisklessAssignment(numPartitions);
                    if (topicAssignment == null) {
                        return new ApiError(Errors.BROKER_NOT_AVAILABLE, "No brokers available to create diskless topic.");
                    }
                    brokerFilter = x -> true;
                }

                for (int partitionId = 0; partitionId < topicAssignment.assignments().size(); partitionId++) {
                    PartitionAssignment partitionAssignment = topicAssignment.assignments().get(partitionId);
                    List<Integer> isr = partitionAssignment.replicas().stream().
                        filter(brokerFilter).toList();
                    // If the ISR is empty, it means that all brokers are fenced or
                    // in controlled shutdown. To be consistent with the replica placer,
                    // we reject the create topic request with INVALID_REPLICATION_FACTOR.
                    if (isr.isEmpty()) {
                        return new ApiError(Errors.INVALID_REPLICATION_FACTOR,
                            "Unable to replicate the partition " + replicationFactor +
                                " time(s): All brokers are currently fenced or in controlled shutdown.");
                    }
                    newParts.put(
                        partitionId,
                        buildPartitionRegistration(partitionAssignment, isr)
                    );
                }
            } catch (InvalidReplicationFactorException e) {
                return new ApiError(Errors.INVALID_REPLICATION_FACTOR,
                    "Unable to replicate the partition " + replicationFactor +
                        " time(s): " + e.getMessage());
            }
            ApiError error = maybeCheckCreateTopicPolicy(() -> new CreateTopicPolicy.RequestMetadata(
                topic.name(), numPartitions, replicationFactor, null, creationConfigs));
            if (error.isFailure()) return error;
        }
        int numPartitions = newParts.size();
        try {
            context.applyPartitionChangeQuota(numPartitions); // check controller mutation quota
        } catch (ThrottlingQuotaExceededException e) {
            log.debug("Topic creation of {} partitions not allowed because quota is violated. Delay time: {}",
                numPartitions, e.throttleTimeMs());
            return ApiError.fromThrowable(e);
        }
        Uuid topicId = Uuid.randomUuid();
        final CreatableTopicResult result = buildCreatableTopicResult(topic, authorizedToReturnConfigs, topicId, creationConfigs, numPartitions, newParts);

        successes.put(topic.name(), result);
        records.add(new ApiMessageAndVersion(new TopicRecord().
            setName(topic.name()).
            setTopicId(topicId), (short) 0));
        List<ApiMessageAndVersion> validConfigRecords = validConfigRecords(topic, configRecords, disklessEnabled);
        // ConfigRecords go after TopicRecord but before PartitionRecord(s).
        records.addAll(validConfigRecords);
        for (Entry<Integer, PartitionRegistration> partEntry : newParts.entrySet()) {
            int partitionIndex = partEntry.getKey();
            PartitionRegistration info = partEntry.getValue();
            records.add(info.toRecord(topicId, partitionIndex, new ImageWriterOptions.Builder(featureControl.metadataVersionOrThrow()).
                setEligibleLeaderReplicasEnabled(featureControl.isElrFeatureEnabled()).
                build()));
        }
        return ApiError.NONE;
    }

    static boolean isSystemTopic(final String topicName) {
        return Topic.isInternal(topicName) || ADDITIONAL_SYSTEM_TOPICS.contains(topicName);
    }

    private boolean disklessEnabledOnTopicCreation(final Map<String, String> creationConfigs) {
        final String disklessEnableConfigValue = creationConfigs.get(DISKLESS_ENABLE_CONFIG);
        final boolean disklessConfigEnabled;
        if (disklessEnableConfigValue != null) {
            disklessConfigEnabled = Boolean.parseBoolean(disklessEnableConfigValue);
        } else {
            disklessConfigEnabled = defaultDisklessEnable;
        }
        return disklessConfigEnabled;
    }

    /**
     * Adds {@code remote.storage.enable=true} after the create-topic interceptors and before
     * {@code incrementalAlterConfig}. {@code putIfAbsent} keeps an explicit {@code false}, so
     * {@code createTopic} rejects that value.
     */
    private void maybeAddRemoteStorageEnableForConsolidation(
        String topicName,
        Map<String, Entry<OpType, String>> keyToOps
    ) {
        if (!isDisklessRemoteStorageConsolidationEnabled || isSystemTopic(topicName)) return;
        Entry<OpType, String> disklessOp = keyToOps.get(DISKLESS_ENABLE_CONFIG);
        boolean disklessEnabled = disklessOp != null
            ? Boolean.parseBoolean(disklessOp.getValue())
            : defaultDisklessEnable;
        if (!disklessEnabled) return;
        keyToOps.putIfAbsent(REMOTE_LOG_STORAGE_ENABLE_CONFIG, new SimpleImmutableEntry<>(SET, "true"));
    }

    private List<ApiMessageAndVersion> validConfigRecords(CreatableTopic topic, List<ApiMessageAndVersion> configRecords, boolean disklessEnabled) {
        final List<ApiMessageAndVersion> validConfigRecord = new ArrayList<>();
        boolean isDisklessEnableDefined = false;
        for (ApiMessageAndVersion configRecord: configRecords) {
            ConfigRecord record;
            try {
                record = (ConfigRecord) configRecord.message();
            } catch (ClassCastException e) {
                log.warn("Received unexpected message type {} for config record: {}",
                    configRecord.message().getClass().getName(), configRecord.message());
                continue;
            }
            // Ensure that diskless enabled config is disabled if it happens to be an internal topic.
            if (record.name().equals(DISKLESS_ENABLE_CONFIG)) {
                ApiMessageAndVersion disklessEnableMessage = new ApiMessageAndVersion(new ConfigRecord()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(String.valueOf(disklessEnabled))
                    .setResourceName(topic.name())
                    .setResourceType(ResourceType.TOPIC.code()), (short) 0);
                validConfigRecord.add(disklessEnableMessage);
                isDisklessEnableDefined = true;
            } else {
                validConfigRecord.add(configRecord);
            }
        }
        // Ensure that diskless.enable config is always persisted when the server default is diskless.
        // For regular topics this records "true"; for system topics this records "false" to prevent
        // DescribeConfigs and effective-config resolution from inheriting the broker default.
        if (!isDisklessEnableDefined && defaultDisklessEnable) {
            validConfigRecord.add(new ApiMessageAndVersion(new ConfigRecord()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue(String.valueOf(disklessEnabled))
                .setResourceName(topic.name())
                .setResourceType(ResourceType.TOPIC.code()), (short) 0));
        }
        return validConfigRecord;
    }

    private CreatableTopicResult buildCreatableTopicResult(
        CreatableTopic topic,
        boolean authorizedToReturnConfigs,
        Uuid topicId,
        Map<String, String> creationConfigs,
        int numPartitions,
        Map<Integer, PartitionRegistration> newParts
    ) {
        CreatableTopicResult result = new CreatableTopicResult().
            setName(topic.name()).
            setTopicId(topicId).
            setErrorCode(NONE.code()).
            setErrorMessage(null);
        if (authorizedToReturnConfigs) {
            Map<String, ConfigEntry> effectiveConfig = configurationControl.
                computeEffectiveTopicConfigs(creationConfigs);
            List<String> configNames = new ArrayList<>(effectiveConfig.keySet());
            configNames.sort(String::compareTo);
            for (String configName : configNames) {
                ConfigEntry entry = effectiveConfig.get(configName);
                String value = entry.isSensitive() ? null : entry.value();
                // If topic is internal/system, diskless must be disabled
                if (isSystemTopic(topic.name()) && configName.equals(DISKLESS_ENABLE_CONFIG)) {
                    value = String.valueOf(false);
                }
                result.configs().add(new CreateTopicsResponseData.CreatableTopicConfigs().
                    setName(entry.name()).
                    setValue(value).
                    setReadOnly(entry.isReadOnly()).
                    setConfigSource(KafkaConfigSchema.translateConfigSource(entry.source()).id()).
                    setIsSensitive(entry.isSensitive()));
            }
            result.setNumPartitions(numPartitions);
            result.setReplicationFactor((short) newParts.values().iterator().next().replicas.length);
            result.setTopicConfigErrorCode(NONE.code());
        } else {
            result.setTopicConfigErrorCode(TOPIC_AUTHORIZATION_FAILED.code());
        }
        return result;
    }

    /**
     * Create a topic assignment for a diskless topic.
     * @return the assignment or {@code null} if there are no brokers available.
     */
    private TopicAssignment createDisklessAssignment(int numPartitions) {
        final Iterator<UsableBroker> usableBrokers = clusterControl.usableBrokers();
        if (!usableBrokers.hasNext()) {
            return null;
        }
        final int brokerId = usableBrokers.next().id();

        List<PartitionAssignment> assignments = new ArrayList<>();
        for (int partition = 0; partition < numPartitions; partition++) {
            assignments.add(new PartitionAssignment(List.of(brokerId), clusterDescriber));
        }
        return new TopicAssignment(assignments);
    }

    private static PartitionRegistration buildPartitionRegistration(
        PartitionAssignment partitionAssignment,
        List<Integer> isr
    ) {
        return new PartitionRegistration.Builder().
            setReplicas(Replicas.toArray(partitionAssignment.replicas())).
            setDirectories(Uuid.toArray(partitionAssignment.directories())).
            setIsr(Replicas.toArray(isr)).
            setLeader(isr.get(0)).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0).
            build();
    }

    private ApiError maybeCheckCreateTopicPolicy(Supplier<CreateTopicPolicy.RequestMetadata> supplier) {
        if (createTopicPolicy.isPresent()) {
            try {
                createTopicPolicy.get().validate(supplier.get());
            } catch (PolicyViolationException e) {
                return new ApiError(Errors.POLICY_VIOLATION, e.getMessage());
            } catch (Throwable e) {
                // return the corresponding API error, but emit the stack trace first if it is an unknown server error
                ApiError apiError = ApiError.fromThrowable(e);
                if (apiError.error() == UNKNOWN_SERVER_ERROR) {
                    log.error("Unknown server error validating Create Topic", e);
                }
                return apiError;
            }
        }
        return ApiError.NONE;
    }

    static void validateNewTopicNames(Map<String, ApiError> topicErrors,
                                      CreatableTopicCollection topics,
                                      Map<String, ? extends Set<String>> topicsWithCollisionChars) {
        for (CreatableTopic topic : topics) {
            if (topicErrors.containsKey(topic.name())) continue;
            try {
                Topic.validate(topic.name());
            } catch (InvalidTopicException e) {
                topicErrors.put(topic.name(),
                    new ApiError(Errors.INVALID_TOPIC_EXCEPTION, e.getMessage()));
            }
            if (Topic.hasCollisionChars(topic.name())) {
                String normalizedName = Topic.unifyCollisionChars(topic.name());
                Set<String> colliding = topicsWithCollisionChars.get(normalizedName);
                if (colliding != null) {
                    topicErrors.put(topic.name(), new ApiError(Errors.INVALID_TOPIC_EXCEPTION,
                        "Topic '" + topic.name() + "' collides with existing topic: " +
                            colliding.iterator().next()));
                }
            }
        }
    }

    static Map<ConfigResource, Map<String, Entry<OpType, String>>>
            computeConfigChanges(Map<String, ApiError> topicErrors,
                                 CreatableTopicCollection topics) {
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges = new HashMap<>();
        for (CreatableTopic topic : topics) {
            if (topicErrors.containsKey(topic.name())) continue;
            Map<String, Entry<OpType, String>> topicConfigs = new HashMap<>();
            List<String> nullConfigs = new ArrayList<>();
            for (CreateTopicsRequestData.CreatableTopicConfig config : topic.configs()) {
                if (config.value() == null) {
                    nullConfigs.add(config.name());
                } else {
                    topicConfigs.put(config.name(), new SimpleImmutableEntry<>(SET, config.value()));
                }
            }
            if (!nullConfigs.isEmpty()) {
                topicErrors.put(topic.name(), new ApiError(Errors.INVALID_CONFIG,
                    "Null value not supported for topic configs: " + String.join(",", nullConfigs)));
            } else if (!topicConfigs.isEmpty()) {
                configChanges.put(new ConfigResource(TOPIC, topic.name()), topicConfigs);
            }
        }
        return configChanges;
    }

    Map<String, ResultOrError<Uuid>> findTopicIds(long offset, Collection<String> names) {
        Map<String, ResultOrError<Uuid>> results = new HashMap<>(names.size());
        for (String name : names) {
            if (name == null) {
                results.put(null, new ResultOrError<>(INVALID_REQUEST, "Invalid null topic name."));
            } else {
                Uuid id = topicsByName.get(name, offset);
                if (id == null) {
                    results.put(name, new ResultOrError<>(
                        new ApiError(UNKNOWN_TOPIC_OR_PARTITION)));
                } else {
                    results.put(name, new ResultOrError<>(id));
                }
            }
        }
        return results;
    }

    Map<String, Uuid> findAllTopicIds(long offset) {
        HashMap<String, Uuid> result = new HashMap<>(topicsByName.size(offset));
        for (Entry<String, Uuid> entry : topicsByName.entrySet(offset)) {
            result.put(entry.getKey(), entry.getValue());
        }
        return result;
    }

    Map<Uuid, ResultOrError<String>> findTopicNames(long offset, Collection<Uuid> ids) {
        Map<Uuid, ResultOrError<String>> results = new HashMap<>(ids.size());
        for (Uuid id : ids) {
            if (id == null || id.equals(Uuid.ZERO_UUID)) {
                results.put(id, new ResultOrError<>(new ApiError(INVALID_REQUEST,
                    "Attempt to find topic with invalid topicId " + id)));
            } else {
                TopicControlInfo topic = topics.get(id, offset);
                if (topic == null) {
                    results.put(id, new ResultOrError<>(new ApiError(UNKNOWN_TOPIC_ID)));
                } else {
                    results.put(id, new ResultOrError<>(topic.name));
                }
            }
        }
        return results;
    }

    ControllerResult<Map<Uuid, ApiError>> deleteTopics(ControllerRequestContext context, Collection<Uuid> ids) {
        Map<Uuid, ApiError> results = new HashMap<>(ids.size());
        List<ApiMessageAndVersion> records =
                BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP, ids.size());
        StringBuilder resultsBuilder = new StringBuilder();
        String resultsPrefix = "";

        for (Uuid id : ids) {
            String topicName = "null";
            ApiError error;
            try {
                log.trace("Starting deletion of topic with ID {}.", id);
                deleteTopic(context, id, records);
                error = ApiError.NONE;
            } catch (ApiException e) {
                error = ApiError.fromThrowable(e);
            } catch (Exception e) {
                log.error("Unexpected deleteTopics error for {}", id, e);
                error = ApiError.fromThrowable(e);
            }

            results.put(id, error);

            if (!error.isFailure() || error.error() != UNKNOWN_TOPIC_ID) {
                topicName = topics.get(id).name;
            }

            resultsBuilder.append(resultsPrefix)
                    .append("{id: ").append(id)
                    .append(", name: ").append(topicName)
                    .append(", result: ")
                    .append(error.isFailure() ? error.error() : "SUCCESS")
                    .append("}");
            resultsPrefix = ", ";
        }

        log.info("DeleteTopics result(s): {}", resultsBuilder);
        return ControllerResult.atomicOf(records, results);
    }

    void deleteTopic(ControllerRequestContext context, Uuid id, List<ApiMessageAndVersion> records) {
        TopicControlInfo topic = topics.get(id);
        if (topic == null) {
            throw new UnknownTopicIdException(UNKNOWN_TOPIC_ID.message());
        }
        int numPartitions = topic.parts.size();
        log.trace("Deleting topic {} with ID {} and {} partitions", topic.name, id, numPartitions);
        try {
            context.applyPartitionChangeQuota(numPartitions); // check controller mutation quota
            log.trace("Checked for a partition change quota on topic {} with ID {}", topic.name, id);
        } catch (ThrottlingQuotaExceededException e) {
            // log a message and rethrow the exception
            log.debug("Topic deletion of {} partitions not allowed because quota is violated. Delay time: {}",
                numPartitions, e.throttleTimeMs());
            throw e;
        }
        records.add(new ApiMessageAndVersion(new RemoveTopicRecord().
            setTopicId(id), (short) 0));
    }

    // VisibleForTesting
    PartitionRegistration getPartition(Uuid topicId, int partitionId) {
        TopicControlInfo topic = topics.get(topicId);
        if (topic == null) {
            return null;
        }
        return topic.parts.get(partitionId);
    }

    // VisibleForTesting
    TopicControlInfo getTopic(Uuid topicId) {
        return topics.get(topicId);
    }

    Uuid getTopicId(String name) {
        return topicsByName.get(name);
    }

    // VisibleForTesting
    BrokersToIsrs brokersToIsrs() {
        return brokersToIsrs;
    }

    // VisibleForTesting
    BrokersToElrs brokersToElrs() {
        return brokersToElrs;
    }

    // VisibleForTesting
    TimelineHashSet<TopicIdPartition> imbalancedPartitions() {
        return imbalancedPartitions;
    }

    ControllerResult<AlterPartitionResponseData> alterPartition(
        ControllerRequestContext context,
        AlterPartitionRequestData request
    ) {
        short requestVersion = context.requestHeader().requestApiVersion();
        clusterControl.checkBrokerEpoch(request.brokerId(), request.brokerEpoch());
        AlterPartitionResponseData response = new AlterPartitionResponseData();
        List<ApiMessageAndVersion> records = new ArrayList<>();
        for (AlterPartitionRequestData.TopicData topicData : request.topics()) {
            AlterPartitionResponseData.TopicData responseTopicData =
                new AlterPartitionResponseData.TopicData().
                    setTopicId(topicData.topicId());
            response.topics().add(responseTopicData);

            Uuid topicId = topicData.topicId();
            if (topicId == null || topicId.equals(Uuid.ZERO_UUID) || !topics.containsKey(topicId)) {
                for (AlterPartitionRequestData.PartitionData partitionData : topicData.partitions()) {
                    responseTopicData.partitions().add(new AlterPartitionResponseData.PartitionData().
                        setPartitionIndex(partitionData.partitionIndex()).
                        setErrorCode(UNKNOWN_TOPIC_ID.code()));
                }
                log.info("Rejecting AlterPartition request for unknown topic ID {}.", topicData.topicId());
                continue;
            }

            TopicControlInfo topic = topics.get(topicId);
            for (AlterPartitionRequestData.PartitionData partitionData : topicData.partitions()) {
                if (requestVersion < 3) {
                    partitionData.setNewIsrWithEpochs(
                        AlterPartitionRequest.newIsrToSimpleNewIsrWithBrokerEpochs(partitionData.newIsr())
                    );
                }

                int partitionId = partitionData.partitionIndex();
                PartitionRegistration partition = topic.parts.get(partitionId);

                Errors validationError = validateAlterPartitionData(
                    request.brokerId(),
                    topic,
                    partitionId,
                    partition,
                    partitionData);

                if (validationError != Errors.NONE) {
                    responseTopicData.partitions().add(
                        new AlterPartitionResponseData.PartitionData()
                            .setPartitionIndex(partitionId)
                            .setErrorCode(validationError.code())
                    );

                    continue;
                }

                PartitionChangeBuilder builder = new PartitionChangeBuilder(
                    partition,
                    topic.id,
                    partitionId,
                    leaderAcceptorFor(topic.name, partition),
                    featureControl.metadataVersionOrThrow(),
                    getTopicEffectiveMinIsr(topic.name),
                    featureControl.isElrFeatureEnabled()
                );
                if (configurationControl.uncleanLeaderElectionEnabledForTopic(topic.name())) {
                    if (isClassicPrefixOnlyOnLocalDisks(partition)) {
                        warnSkippingUncleanElectionForLocalClassicPrefix(topic.name, partitionId);
                    } else {
                        builder.setElection(PartitionChangeBuilder.Election.UNCLEAN);
                    }
                }
                Optional<ApiMessageAndVersion> record = builder
                    .setTargetIsrWithBrokerStates(partitionData.newIsrWithEpochs())
                    .setTargetLeaderRecoveryState(LeaderRecoveryState.of(partitionData.leaderRecoveryState()))
                    .setDefaultDirProvider(clusterDescriber)
                    .build();
                if (record.isPresent()) {
                    records.add(record.get());
                    PartitionChangeRecord change = (PartitionChangeRecord) record.get().message();
                    PartitionRegistration originalPartition = partition;
                    partition = originalPartition.merge(change);
                    if (log.isDebugEnabled()) {
                        log.debug("Node {} has altered ISR for {}-{}. {}",
                            request.brokerId(), topic.name, partitionId, logPartitionChangeInfo(originalPartition, partition));
                    }
                    if (change.leader() != request.brokerId() &&
                            change.leader() != NO_LEADER_CHANGE) {
                        // Normally, an AlterPartition request, which is made by the partition
                        // leader itself, is not allowed to modify the partition leader.
                        // However, if there is an ongoing partition reassignment and the
                        // ISR change completes it, then the leader may change as part of
                        // the changes made during reassignment cleanup.
                        //
                        // In this case, we report back NEW_LEADER_ELECTED to the leader
                        // which made the AlterPartition request. This lets it know that it must
                        // fetch new metadata before trying again. This return code is
                        // unusual because we both return an error and generate a new
                        // metadata record. We usually only do one or the other.
                        Errors error = NEW_LEADER_ELECTED;
                        log.info("AlterPartition request from node {} for {}-{} completed " +
                            "the ongoing partition reassignment and triggered a leadership change {}. Returning {}.",
                            request.brokerId(), topic.name, partitionId,
                            logPartitionChangeInfo(originalPartition, partition), error);
                        responseTopicData.partitions().add(new AlterPartitionResponseData.PartitionData().
                            setPartitionIndex(partitionId).
                            setErrorCode(error.code()));
                        continue;
                    } else if (isReassignmentInProgress(partition)) {
                        log.info("AlterPartition request from node {} for {}-{} completed " +
                            "the ongoing partition reassignment. {}",
                            request.brokerId(), topic.name, partitionId, logPartitionChangeInfo(originalPartition, partition));
                    }
                }

                /* Setting the LeaderRecoveryState field is always safe because it will always be the
                 * same as the value set in the request. For version 0, that is always the default
                 * RECOVERED which is ignored when serializing to version 0. For any other version, the
                 * LeaderRecoveryState field is supported.
                 */
                responseTopicData.partitions().add(new AlterPartitionResponseData.PartitionData().
                    setPartitionIndex(partitionId).
                    setErrorCode(Errors.NONE.code()).
                    setLeaderId(partition.leader).
                    setIsr(Replicas.toList(partition.isr)).
                    setLeaderRecoveryState(partition.leaderRecoveryState.value()).
                    setLeaderEpoch(partition.leaderEpoch).
                    setPartitionEpoch(partition.partitionEpoch));
            }
        }

        return ControllerResult.of(records, response);
    }

    ControllerResult<InitDisklessLogResponseData> initDisklessLog(
        ControllerRequestContext context,
        InitDisklessLogRequestData request
    ) {
        clusterControl.checkBrokerEpoch(request.brokerId(), request.brokerEpoch());
        List<ApiMessageAndVersion> records = new ArrayList<>();
        List<InitDisklessLogResponseData.TopicResponse> topicResponses = new ArrayList<>();
        // The records of this request go to the Raft client in batches of at most 10,000 records. A batch over
        // the size limit fails the whole request and makes the active controller resign. The broker sends the
        // partitions that don't fit again in a later request.
        int producerStateEntries = 0;

        for (InitDisklessLogRequestData.TopicData topicData : request.topics()) {
            Uuid topicId = topicData.topicId();
            List<InitDisklessLogResponseData.PartitionResponse> partitionResponses = new ArrayList<>();

            if (!topics.containsKey(topicId)) {
                for (InitDisklessLogRequestData.PartitionData partitionData : topicData.partitions()) {
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionData.partitionId())
                        .setErrorCode(UNKNOWN_TOPIC_ID.code()));
                }
                log.info("Rejecting InitDisklessLog request for unknown topic ID {}.", topicId);
                topicResponses.add(new InitDisklessLogResponseData.TopicResponse()
                    .setTopicId(topicId)
                    .setPartitions(partitionResponses));
                continue;
            }

            TopicControlInfo topic = topics.get(topicId);

            for (InitDisklessLogRequestData.PartitionData partitionData : topicData.partitions()) {
                int partitionId = partitionData.partitionId();
                PartitionRegistration partition = topic.parts.get(partitionId);

                if (partition == null) {
                    log.info("Rejecting InitDisklessLog request for unknown partition {}-{}.",
                        topic.name, partitionId);
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(UNKNOWN_TOPIC_OR_PARTITION.code()));
                    continue;
                }

                // If the partition leader has a higher leader/partition epoch, then it is likely
                // that this node is no longer the active controller. We return NOT_CONTROLLER in
                // this case to give the leader an opportunity to find the new controller.
                if (partitionData.leaderEpoch() > partition.leaderEpoch) {
                    log.debug("Rejecting InitDisklessLog request from node {} for {}-{} because " +
                            "the current leader epoch is {}, which is less than the provided value {}.",
                        request.brokerId(), topic.name, partitionId,
                        partition.leaderEpoch, partitionData.leaderEpoch());
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(NOT_CONTROLLER.code()));
                    continue;
                }

                if (partitionData.leaderEpoch() < partition.leaderEpoch) {
                    log.debug("Rejecting InitDisklessLog request from node {} for {}-{} because " +
                            "the current leader epoch is {}, not {}.",
                        request.brokerId(), topic.name, partitionId,
                        partition.leaderEpoch, partitionData.leaderEpoch());
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(FENCED_LEADER_EPOCH.code()));
                    continue;
                }

                if (request.brokerId() != partition.leader) {
                    log.info("Rejecting InitDisklessLog request from node {} for {}-{} because " +
                            "the current leader is {}.",
                        request.brokerId(), topic.name, partitionId, partition.leader);
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                if (partitionData.disklessStartOffset() < 0) {
                    log.info("Rejecting InitDisklessLog request from node {} for {}-{} because " +
                            "disklessStartOffset {} is invalid.",
                        request.brokerId(), topic.name, partitionId, partitionData.disklessStartOffset());
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                if (partition.classicToDisklessStartOffset != PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING) {
                    log.info("Rejecting InitDisklessLog request from node {} for {}-{} because " +
                            "the partition is not switch-pending (classicToDisklessStartOffset={}).",
                        request.brokerId(), topic.name, partitionId, partition.classicToDisklessStartOffset);
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                if (producerStateEntries + partitionData.producerStates().size() >
                        InitDisklessLogFields.MAX_PRODUCER_STATE_ENTRIES) {
                    log.info("Rejecting InitDisklessLog request from node {} for {}-{} because its {} producer " +
                            "state entries don't fit in the metadata batch of this request, which already " +
                            "holds {} of at most {} entries.",
                        request.brokerId(), topic.name, partitionId, partitionData.producerStates().size(),
                        producerStateEntries, InitDisklessLogFields.MAX_PRODUCER_STATE_ENTRIES);
                    partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(RECORD_LIST_TOO_LARGE.code()));
                    continue;
                }
                producerStateEntries += partitionData.producerStates().size();

                List<InitDisklessLogFields.ProducerStateEntry> producerStates =
                    partitionData.producerStates().stream()
                        .map(ps -> new InitDisklessLogFields.ProducerStateEntry(
                            ps.producerId(),
                            ps.producerEpoch(),
                            ps.baseSequence(),
                            ps.lastSequence(),
                            ps.assignedOffset(),
                            ps.batchMaxTimestamp()))
                        .toList();

                // Capture the partition's current leader epoch as the diskless leader epoch (E_d). The
                // classic-to-diskless switch already bumped the leader epoch, so this value is strictly
                // greater than every classic-prefix epoch. Capturing it here, at the commit, keeps it
                // correct even if a leader change landed in the meantime. E_d is stamped onto materialized
                // diskless batches and answers OffsetsForLeaderEpoch so that a stale classic tail truncates
                // back to the seal.
                int disklessLeaderEpoch = partition.leaderEpoch;

                PartitionChangeRecord record = new PartitionChangeRecord()
                    .setTopicId(topicId)
                    .setPartitionId(partitionId);
                record.unknownTaggedFields().add(
                    InitDisklessLogFields.encodeClassicToDisklessStartOffset(partitionData.disklessStartOffset()));
                if (!producerStates.isEmpty()) {
                    record.unknownTaggedFields().add(
                        InitDisklessLogFields.encodeProducerStates(producerStates));
                }
                record.unknownTaggedFields().add(
                    InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch));
                // The record that starts phase 2 and a lowered seal set the diskless leader epoch again.
                // This field keeps the first value. A broker treats the epoch of a consumer position
                // as a classic epoch if it's below this value.
                record.unknownTaggedFields().add(
                    InitDisklessLogFields.encodeInitialDisklessLeaderEpoch(disklessLeaderEpoch));

                records.add(new ApiMessageAndVersion(record, (short) 0));

                log.info("InitDisklessLog for {}-{}: classicToDisklessStartOffset={}, disklessLeaderEpoch={}, producerStates.size={}",
                    topic.name, partitionId, partitionData.disklessStartOffset(), disklessLeaderEpoch,
                    producerStates.size());

                partitionResponses.add(new InitDisklessLogResponseData.PartitionResponse()
                    .setPartitionId(partitionId)
                    .setErrorCode(NONE.code()));
            }

            topicResponses.add(new InitDisklessLogResponseData.TopicResponse()
                .setTopicId(topicId)
                .setPartitions(partitionResponses));
        }

        return ControllerResult.of(records, new InitDisklessLogResponseData().setTopics(topicResponses));
    }

    ControllerResult<SetClassicPrefixInRemoteStorageResponseData> setClassicPrefixInRemoteStorage(
        ControllerRequestContext context,
        SetClassicPrefixInRemoteStorageRequestData request
    ) {
        clusterControl.checkBrokerEpoch(request.brokerId(), request.brokerEpoch());
        List<ApiMessageAndVersion> records = new ArrayList<>();
        List<SetClassicPrefixInRemoteStorageResponseData.TopicResponse> topicResponses = new ArrayList<>();

        for (SetClassicPrefixInRemoteStorageRequestData.TopicData topicData : request.topics()) {
            Uuid topicId = topicData.topicId();
            List<SetClassicPrefixInRemoteStorageResponseData.PartitionResponse> partitionResponses = new ArrayList<>();

            if (!topics.containsKey(topicId)) {
                for (SetClassicPrefixInRemoteStorageRequestData.PartitionData partitionData : topicData.partitions()) {
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionData.partitionId())
                        .setErrorCode(UNKNOWN_TOPIC_ID.code()));
                }
                log.info("Rejecting SetClassicPrefixInRemoteStorage request for unknown topic ID {}.", topicId);
                topicResponses.add(new SetClassicPrefixInRemoteStorageResponseData.TopicResponse()
                    .setTopicId(topicId)
                    .setPartitions(partitionResponses));
                continue;
            }

            TopicControlInfo topic = topics.get(topicId);

            for (SetClassicPrefixInRemoteStorageRequestData.PartitionData partitionData : topicData.partitions()) {
                int partitionId = partitionData.partitionId();
                PartitionRegistration partition = topic.parts.get(partitionId);

                if (partition == null) {
                    log.info("Rejecting SetClassicPrefixInRemoteStorage request for unknown partition {}-{}.",
                        topic.name, partitionId);
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(UNKNOWN_TOPIC_OR_PARTITION.code()));
                    continue;
                }

                if (partition.classicPrefixInRemoteStorage) {
                    // The commit increased the leader epoch, so a retry after a lost response carries the old one.
                    if (partitionData.classicToDisklessStartOffset() != partition.classicToDisklessStartOffset) {
                        log.info("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                                "the flag is set with seal {}, not {}.",
                            request.brokerId(), topic.name, partitionId,
                            partition.classicToDisklessStartOffset, partitionData.classicToDisklessStartOffset());
                        partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                            .setPartitionId(partitionId)
                            .setErrorCode(INVALID_REQUEST.code()));
                    } else {
                        log.debug("Replying with no record for SetClassicPrefixInRemoteStorage request from node {} " +
                                "for {}-{} because the flag is set with seal {}",
                            request.brokerId(), topic.name, partitionId, partition.classicToDisklessStartOffset);
                        partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                            .setPartitionId(partitionId)
                            .setErrorCode(NONE.code()));
                    }
                    continue;
                }

                // If the partition leader has a higher leader/partition epoch, then it is likely
                // that this node is no longer the active controller. We return NOT_CONTROLLER in
                // this case to give the leader an opportunity to find the new controller.
                if (partitionData.leaderEpoch() > partition.leaderEpoch) {
                    log.debug("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                            "the current leader epoch is {}, which is less than the provided value {}.",
                        request.brokerId(), topic.name, partitionId,
                        partition.leaderEpoch, partitionData.leaderEpoch());
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(NOT_CONTROLLER.code()));
                    continue;
                }

                if (partitionData.leaderEpoch() < partition.leaderEpoch) {
                    log.debug("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                            "the current leader epoch is {}, not {}.",
                        request.brokerId(), topic.name, partitionId,
                        partition.leaderEpoch, partitionData.leaderEpoch());
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(FENCED_LEADER_EPOCH.code()));
                    continue;
                }

                if (request.brokerId() != partition.leader) {
                    log.info("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                            "the current leader is {}.",
                        request.brokerId(), topic.name, partitionId, partition.leader);
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                long seal = partition.classicToDisklessStartOffset;
                if (seal < 0 || seal != partitionData.classicToDisklessStartOffset()) {
                    log.info("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                            "the committed seal is {}, not {}.",
                        request.brokerId(), topic.name, partitionId, seal, partitionData.classicToDisklessStartOffset());
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                // Only -1 (no classic record below the seal) and epochs up to the current leader epoch are valid.
                // No record carries a higher epoch. With any other value, every replica fails the epoch check at
                // seal - 1 and deletes its log. The rebuild then finds no remote segment in that epoch and retries.
                int lastClassicLeaderEpoch = partitionData.lastClassicLeaderEpoch();
                if (lastClassicLeaderEpoch < PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH ||
                        lastClassicLeaderEpoch > partition.leaderEpoch) {
                    log.info("Rejecting SetClassicPrefixInRemoteStorage request from node {} for {}-{} because " +
                            "the last classic leader epoch {} is outside [{}, {}].",
                        request.brokerId(), topic.name, partitionId, lastClassicLeaderEpoch,
                        PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH, partition.leaderEpoch);
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(INVALID_REQUEST.code()));
                    continue;
                }

                List<Integer> targetIsr = Arrays.stream(partition.replicas)
                    .filter(clusterControl::isActive)
                    .boxed()
                    .toList();
                Optional<ApiMessageAndVersion> partitionChange = new PartitionChangeBuilder(
                    partition,
                    topicId,
                    partitionId,
                    // The partition is still in phase 1 here, but this record moves it to phase 2.
                    // Elect the leader by phase-2 rules: any active replica, whatever its directory.
                    clusterControl::isActive,
                    featureControl.metadataVersionOrThrow(),
                    getTopicEffectiveMinIsr(topic.name),
                    featureControl.isElrFeatureEnabled()
                )
                    .setTargetIsr(targetIsr)
                    .setClassicPrefixInRemoteStorage(lastClassicLeaderEpoch)
                    .setDefaultDirProvider(clusterDescriber)
                    .build();
                if (partitionChange.isEmpty()) {
                    // The flag sets the leader field, so build() always returns a record.
                    log.error("SetClassicPrefixInRemoteStorage built no record for {}-{}: {}",
                        topic.name, partitionId, partition);
                    partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                        .setPartitionId(partitionId)
                        .setErrorCode(UNKNOWN_SERVER_ERROR.code()));
                    continue;
                }

                records.add(partitionChange.get());

                partitionResponses.add(new SetClassicPrefixInRemoteStorageResponseData.PartitionResponse()
                    .setPartitionId(partitionId)
                    .setErrorCode(NONE.code()));
            }

            topicResponses.add(new SetClassicPrefixInRemoteStorageResponseData.TopicResponse()
                .setTopicId(topicId)
                .setPartitions(partitionResponses));
        }

        return ControllerResult.of(records, new SetClassicPrefixInRemoteStorageResponseData().setTopics(topicResponses));
    }

    /**
     * Alters the classic-to-diskless switch of a single partition for an operator. Unlike {@link #initDisklessLog},
     * the caller is an administrator rather than the partition leader, so this performs no leader/epoch fencing.
     * Without a leader ID, the controller accepts two seal offsets and rejects every other one:
     *
     * <ul>
     *   <li>{@code -2} ({@link PartitionRegistration#CLASSIC_TO_DISKLESS_SWITCH_PENDING}) re-arms a pending switch.
     *   The record re-sets the leader to bump the leader epoch, so the leader seals again and re-drives
     *   {@code InitDisklessLog}, as after the switch-pending mark.</li>
     *   <li>A seal of at least {@code 0} lowers a committed seal in phase 1. An operator uses it after an
     *   election picks a leader whose log ends below the seal: the leader marks the partition offline. The
     *   partition loses the records between the new seal and the old one.</li>
     * </ul>
     *
     * The controller doesn't accept an operator seal for a pending switch: only the leader knows its log end
     * offset and the producer states that the seal commits.
     *
     * With a leader ID, the controller elects that replica in phase 1 and keeps the seal. For more information,
     * see {@link #electPhaseOneLeader}.
     */
    ControllerResult<AlterDisklessSwitchResponseData> alterDisklessSwitch(
        AlterDisklessSwitchRequestData request
    ) {
        long sealOffset = request.sealOffset();
        boolean election = request.leaderId() != NO_LEADER;
        if (election) {
            if (request.leaderId() < 0) {
                throw new InvalidRequestException("Invalid leader ID " + request.leaderId() + "; AlterDisklessSwitch " +
                    "accepts a broker ID, which elects that replica in phase 1, or -1, which keeps the leader.");
            }
            if (sealOffset != PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET) {
                throw new InvalidRequestException("Invalid seal offset " + sealOffset + " with leader ID " +
                    request.leaderId() + "; an election keeps the seal, so the seal offset must be -1.");
            }
        } else if (sealOffset != PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING && sealOffset < 0) {
            throw new InvalidRequestException("Invalid seal offset " + sealOffset + "; AlterDisklessSwitch " +
                "accepts -2, which re-arms a pending switch, or a seal of at least 0, which lowers a committed seal.");
        }
        Uuid topicId = topicsByName.get(request.topicName());
        if (topicId == null) {
            throw new UnknownTopicOrPartitionException("Topic not found: " + request.topicName());
        }
        if (!isDisklessTopic(request.topicName())) {
            throw new InvalidRequestException("Topic " + request.topicName() + " does not have " +
                DISKLESS_ENABLE_CONFIG + " enabled. AlterDisklessSwitch only operates on topics that are being " +
                "switched to diskless.");
        }
        PartitionRegistration partition = topics.get(topicId).parts.get(request.partitionIndex());
        String partitionName = request.topicName() + "-" + request.partitionIndex();
        if (partition == null) {
            throw new UnknownTopicOrPartitionException("Partition not found: " + partitionName);
        }
        if (election) {
            ApiMessageAndVersion electionRecord = electPhaseOneLeader(
                request.topicName(), topicId, request.partitionIndex(), partition, request.leaderId());
            return ControllerResult.of(List.of(electionRecord), new AlterDisklessSwitchResponseData());
        }

        PartitionChangeRecord record = new PartitionChangeRecord()
            .setTopicId(topicId)
            .setPartitionId(request.partitionIndex());
        if (sealOffset == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING) {
            if (partition.classicToDisklessStartOffset != PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING) {
                throw new InvalidRequestException("Cannot re-arm the classic-to-diskless switch for " + partitionName +
                    ": the switch isn't pending (classicToDisklessStartOffset=" +
                    partition.classicToDisklessStartOffset + ").");
            }
            record.setLeader(partition.leader);
            record.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            log.info("AlterDisklessSwitch re-armed the switch for {}", partitionName);
        } else {
            long committedSeal = partition.classicToDisklessStartOffset;
            if (committedSeal < 0) {
                throw new InvalidRequestException("Cannot lower the seal of " + partitionName + ": it has no " +
                    "committed seal (classicToDisklessStartOffset=" + committedSeal + ").");
            }
            if (partition.classicPrefixInRemoteStorage) {
                throw new InvalidRequestException("Cannot lower the seal of " + partitionName + ": the switch is " +
                    "in phase 2, and remote storage holds the classic prefix up to the committed seal.");
            }
            if (sealOffset >= committedSeal) {
                throw new InvalidRequestException("Invalid seal offset " + sealOffset + " for " + partitionName +
                    ": it must be lower than the committed seal (" + committedSeal + ").");
            }
            // Like the leader-driven commit, set the current leader epoch as the diskless leader epoch. The
            // producer states stay as committed.
            record.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(sealOffset));
            record.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(partition.leaderEpoch));
            log.info("AlterDisklessSwitch lowered the seal of {} from {} to {}", partitionName, committedSeal,
                sealOffset);
        }

        return ControllerResult.of(List.of(new ApiMessageAndVersion(record, (short) 0)),
            new AlterDisklessSwitchResponseData());
    }

    /**
     * Elects the replica that an operator chose as the leader of a partition in phase 1 of the
     * classic-to-diskless switch.
     *
     * In phase 1 only the replicas' local disks hold the classic prefix, so the controller blocks unclean
     * leader election. If no ISR member holds the prefix anymore, no other path can bring the partition back.
     * The controller can't check the chosen replica's log, because it doesn't know replica log end offsets.
     * The broker checks it: a leader whose log ends below a committed seal marks the partition offline, and
     * the operator then lowers the seal.
     *
     * The election follows the unclean leader election rules for the chosen replica alone. If the replica is
     * outside the ISR, the record resets the ISR to it and sets the leader recovery state to
     * {@code RECOVERING}. While the switch is pending, the new leader seals at its own log end offset.
     *
     * In phase 1 the controller stages a reassignment, so the adding replicas are replicas of the partition
     * before they join the ISR. The controller rejects the election of such a replica. With an ISR of only
     * that replica, the next partition change completes the reassignment and drops the removing replicas,
     * which can store the only copy of the classic prefix. The election of any other replica stays possible
     * during a reassignment, and it never completes one.
     */
    private ApiMessageAndVersion electPhaseOneLeader(
        String topicName,
        Uuid topicId,
        int partitionId,
        PartitionRegistration partition,
        int leaderId
    ) {
        String partitionName = topicName + "-" + partitionId;
        if (!isClassicPrefixOnlyOnLocalDisks(partition)) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": the partition isn't in phase 1 of the classic-to-diskless switch " +
                "(classicToDisklessStartOffset=" + partition.classicToDisklessStartOffset +
                ", classicPrefixInRemoteStorage=" + partition.classicPrefixInRemoteStorage + ").");
        }
        if (!Replicas.contains(partition.replicas, leaderId)) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": it isn't a replica of the partition (replicas=" +
                Arrays.toString(partition.replicas) + ").");
        }
        if (partition.leader == leaderId) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": it already leads the partition.");
        }
        if (!Replicas.contains(partition.isr, leaderId) && Replicas.contains(partition.addingReplicas, leaderId)) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": a reassignment is adding it, and it's outside the ISR. Elect a replica that " +
                "the reassignment doesn't add.");
        }
        IntPredicate isAcceptableLeader = leaderAcceptorFor(topicName, partition);
        if (!isAcceptableLeader.test(leaderId)) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": it isn't active, or the log directory of its replica is offline.");
        }

        // Only the chosen replica is acceptable, so the builder never keeps the current leader or picks another one.
        Optional<ApiMessageAndVersion> record = new PartitionChangeBuilder(
            partition,
            topicId,
            partitionId,
            replica -> replica == leaderId && isAcceptableLeader.test(replica),
            featureControl.metadataVersionOrThrow(),
            getTopicEffectiveMinIsr(topicName),
            featureControl.isElrFeatureEnabled()
        )
            .setElection(PartitionChangeBuilder.Election.UNCLEAN)
            .setDefaultDirProvider(clusterDescriber)
            .build();
        if (record.isEmpty()) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": the election changes nothing.");
        }
        // The builder completes a reassignment whose adding replicas are all in the ISR before it elects a
        // leader. It then drops the removing replicas, and a removing replica can't become the leader.
        PartitionChangeRecord change = (PartitionChangeRecord) record.get().message();
        if (change.leader() != leaderId || change.replicas() != null) {
            throw new InvalidRequestException("Cannot elect broker " + leaderId + " as the leader of " +
                partitionName + ": the election would complete a reassignment and change the replicas of the " +
                "partition.");
        }
        log.info("AlterDisklessSwitch elected broker {} as the leader of {} in phase 1. Previous partition: {}",
            leaderId, partitionName, partition);
        return record.get();
    }

    private static String logPartitionChangeInfo(PartitionRegistration oldRegistration, PartitionRegistration newRegistration) {
        return String.format("isr: %s -> %s, replicaSet: %s -> %s, partitionEpoch: %d -> %d, leaderEpoch: %d -> %d",
            Arrays.toString(oldRegistration.isr), Arrays.toString(newRegistration.isr),
            Arrays.toString(oldRegistration.replicas), Arrays.toString(newRegistration.replicas),
            oldRegistration.partitionEpoch, newRegistration.partitionEpoch,
            oldRegistration.leaderEpoch, newRegistration.leaderEpoch);
    }

    /**
     * Validates that a batch of topics will create at most {@value MAX_PARTITIONS_PER_BATCH}. Exceeding this number of topics per batch
     * has led to out-of-memory exceptions. We use this validation to fail earlier to avoid allocating the memory.
     * Validates an upper bound number of partitions. The actual number may be smaller if some topics are misconfigured.
     *
     * @param request a batch of topics to create.
     * @param defaultNumPartitions default number of partitions to assign if unspecified.
     * @throws PolicyViolationException if total number of partitions exceeds {@value MAX_PARTITIONS_PER_BATCH}.
     */
    static void validateTotalNumberOfPartitions(CreateTopicsRequestData request, int defaultNumPartitions) {
        long totalPartitions = 0;
        for (CreatableTopic topic: request.topics()) {
            if (topic.assignments().isEmpty()) {
                if (topic.numPartitions() == -1) {
                    totalPartitions += defaultNumPartitions;
                } else if (topic.numPartitions() > 0) {
                    totalPartitions += topic.numPartitions();
                }
            } else {
                totalPartitions += topic.assignments().size();
            }
            if (totalPartitions > MAX_PARTITIONS_PER_BATCH) {
                throw new PolicyViolationException("Excessively large number of partitions per request.");
            }
        }
    }

    /**
     * Validates that a batch of partition changes will create at most {@value MAX_PARTITIONS_PER_BATCH} additional partitions.
     *
     * @param topicsToCreate a batch of new partitions to create.
     *
     * @throws PolicyViolationException if total number of partitions exceeds {@value MAX_PARTITIONS_PER_BATCH}.
     */
    void validateTotalNumberOfPartitions(List<CreatePartitionsTopic> topicsToCreate) {
        long totalAdditionalPartitions = 0;
        for (CreatePartitionsTopic topic : topicsToCreate) {
            if (topic.count() < 0) {
                continue;
            }
            Uuid topicId = this.topicsByName.get(topic.name());
            if (topicId == null) {
                continue;
            }
            int additionalPartitions = topic.count() - topics.get(topicId).parts.size();
            if (additionalPartitions <= 0) {
                continue;
            }
            totalAdditionalPartitions += additionalPartitions;
            if (totalAdditionalPartitions > MAX_PARTITIONS_PER_BATCH) {
                throw new PolicyViolationException(
                    "Excessively large number of additional partitions per request."
                );
            }
        }
    }

    /**
     * Validate the partition information included in the alter partition request.
     *
     * @param brokerId id of the broker requesting the alter partition
     * @param topic current topic information store by the replication manager
     * @param partitionId partition id being altered
     * @param partition current partition registration for the partition being altered
     * @param partitionData partition data from the alter partition request
     *
     * @return Errors.NONE for valid alter partition data; otherwise the validation error
     */
    private Errors validateAlterPartitionData(
        int brokerId,
        TopicControlInfo topic,
        int partitionId,
        PartitionRegistration partition,
        AlterPartitionRequestData.PartitionData partitionData
    ) {
        if (partition == null) {
            log.info("Rejecting AlterPartition request for unknown partition {}-{}.",
                    topic.name, partitionId);

            return UNKNOWN_TOPIC_OR_PARTITION;
        }

        // If the partition leader has a higher leader/partition epoch, then it is likely
        // that this node is no longer the active controller. We return NOT_CONTROLLER in
        // this case to give the leader an opportunity to find the new controller.
        if (partitionData.leaderEpoch() > partition.leaderEpoch) {
            log.debug("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the current leader epoch is {}, which is lower than the request value {}. {}",
                brokerId, topic.name, partitionId, partition.leaderEpoch, partitionData.leaderEpoch(),
                logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));
            return NOT_CONTROLLER;
        }
        if (partitionData.partitionEpoch() > partition.partitionEpoch) {
            log.debug("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the current partition epoch is {}, which is lower than the request value {}. {}",
                brokerId, topic.name, partitionId, partition.partitionEpoch, partitionData.partitionEpoch(),
                logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));
            return NOT_CONTROLLER;
        }
        if (partitionData.leaderEpoch() < partition.leaderEpoch) {
            log.debug("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the current leader epoch is {}, not {}. {}", brokerId, topic.name,
                    partitionId, partition.leaderEpoch, partitionData.leaderEpoch(),
                    logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return FENCED_LEADER_EPOCH;
        }
        if (brokerId != partition.leader) {
            log.info("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the current leader is {}. {}", brokerId, topic.name,
                    partitionId, partition.leader, logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_REQUEST;
        }
        if (partitionData.partitionEpoch() < partition.partitionEpoch) {
            log.info("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the current partition epoch is {}, not {}. {}", brokerId,
                    topic.name, partitionId, partition.partitionEpoch,
                    partitionData.partitionEpoch(), logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_UPDATE_VERSION;
        }

        int[] newIsr = partitionData.newIsrWithEpochs().stream()
            .mapToInt(BrokerState::brokerId).toArray();

        if (!Replicas.validateIsr(partition.replicas, newIsr)) {
            log.error("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "it specified an invalid ISR. {}", brokerId,
                    topic.name, partitionId, logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_REQUEST;
        }
        if (!Replicas.contains(newIsr, partition.leader)) {
            // The ISR must always include the current leader.
            log.error("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "it specified an invalid ISR that doesn't include itself. {}",
                    brokerId, topic.name, partitionId,
                    logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_REQUEST;
        }
        LeaderRecoveryState leaderRecoveryState = LeaderRecoveryState.of(partitionData.leaderRecoveryState());
        if (leaderRecoveryState == LeaderRecoveryState.RECOVERING && newIsr.length > 1) {
            log.info("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the ISR had more than one replica while the leader was still " +
                    "recovering from an unclean leader election {}. {}",
                    brokerId, topic.name, partitionId, leaderRecoveryState,
                    logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_REQUEST;
        }
        if (partition.leaderRecoveryState == LeaderRecoveryState.RECOVERED &&
                leaderRecoveryState == LeaderRecoveryState.RECOVERING) {
            log.info("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "the leader recovery state cannot change from RECOVERED to RECOVERING. {}",
                    brokerId, topic.name, partitionId,
                    logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));

            return INVALID_REQUEST;
        }

        List<IneligibleReplica> ineligibleReplicas = ineligibleReplicasForIsr(partitionData.newIsrWithEpochs());
        if (!ineligibleReplicas.isEmpty()) {
            log.info("Rejecting AlterPartition request from node {} for {}-{} because " +
                    "it specified ineligible replicas {} in the new ISR. {}",
                    brokerId, topic.name, partitionId, ineligibleReplicas,
                    logPartitionChangeInfo(partition, partitionData.newIsrWithEpochs()));
            return INELIGIBLE_REPLICA;
        }

        return Errors.NONE;
    }

    private static String logPartitionChangeInfo(
        PartitionRegistration partition,
        List<BrokerState> requestedIsr
    ) {
        return String.format("Proposed ISR was %s and current ISR is %s. " +
                "Current replica set is %s. Current partitionEpoch is %d. Current leaderEpoch is %d.",
            requestedIsr, Arrays.toString(partition.isr), Arrays.toString(partition.replicas),
            partition.partitionEpoch, partition.leaderEpoch);
    }

    private List<IneligibleReplica> ineligibleReplicasForIsr(List<BrokerState> brokerStates) {
        List<IneligibleReplica> ineligibleReplicas = new ArrayList<>(0);
        for (BrokerState brokerState : brokerStates) {
            int brokerId = brokerState.brokerId();
            BrokerRegistration registration = clusterControl.registration(brokerId);
            if (registration == null) {
                ineligibleReplicas.add(new IneligibleReplica(brokerId, "not registered"));
            } else if (registration.inControlledShutdown()) {
                ineligibleReplicas.add(new IneligibleReplica(brokerId, "shutting down"));
            } else if (registration.fenced()) {
                ineligibleReplicas.add(new IneligibleReplica(brokerId, "fenced"));
            } else if (brokerState.brokerEpoch() != -1 && registration.epoch() != brokerState.brokerEpoch()) {
                // The given broker epoch should match with the broker epoch in the broker registration, except the
                // given broker epoch is -1 which means skipping the broker epoch verification.
                ineligibleReplicas.add(new IneligibleReplica(brokerId,
                    "broker epoch mismatch: requested=" + brokerState.brokerEpoch()
                        + " VS expected=" + registration.epoch()));
            }
        }
        return ineligibleReplicas;
    }

    /**
     * Generate the appropriate records to handle a broker being fenced.
     *
     * First, we remove this broker from any ISR. Then we generate a
     * BrokerRegistrationChangeRecord.
     *
     * @param brokerId      The broker id.
     * @param records       The record list to append to.
     */
    void handleBrokerFenced(int brokerId, List<ApiMessageAndVersion> records) {
        BrokerRegistration brokerRegistration = clusterControl.brokerRegistrations().get(brokerId);
        if (brokerRegistration == null) {
            throw new RuntimeException("Can't find broker registration for broker " + brokerId);
        }
        generateLeaderAndIsrUpdates("handleBrokerFenced", brokerId, NO_LEADER, NO_LEADER, records,
            brokersToIsrs.partitionsWithBrokerInIsr(brokerId));
        records.add(new ApiMessageAndVersion(new BrokerRegistrationChangeRecord().
            setBrokerId(brokerId).setBrokerEpoch(brokerRegistration.epoch()).
            setFenced(BrokerRegistrationFencingChange.FENCE.value()),
            (short) 0));
    }

    /**
     * Generate the appropriate records to handle a broker being unregistered.
     *
     * First, we remove this broker from any ISR or ELR. Then we generate an
     * UnregisterBrokerRecord.
     *
     * @param brokerId      The broker id.
     * @param brokerEpoch   The broker epoch.
     * @param records       The record list to append to.
     */
    void handleBrokerUnregistered(int brokerId, long brokerEpoch,
                                  List<ApiMessageAndVersion> records) {
        generateLeaderAndIsrUpdates("handleBrokerUnregistered", brokerId, NO_LEADER, NO_LEADER, records,
            brokersToIsrs.partitionsWithBrokerInIsr(brokerId));
        generateLeaderAndIsrUpdates("handleBrokerUnregistered", brokerId, NO_LEADER, NO_LEADER, records,
            brokersToElrs.partitionsWithBrokerInElr(brokerId));
        records.add(new ApiMessageAndVersion(new UnregisterBrokerRecord().
            setBrokerId(brokerId).setBrokerEpoch(brokerEpoch),
            (short) 0));
    }

    /**
     * Generate the appropriate records to handle a broker becoming unfenced.
     *
     * First, we create a BrokerRegistrationChangeRecord. Then, we check if there are any
     * partitions that don't currently have a leader that should be led by the newly
     * unfenced broker.
     *
     * @param brokerId      The broker id.
     * @param brokerEpoch   The broker epoch.
     * @param records       The record list to append to.
     */
    void handleBrokerUnfenced(int brokerId, long brokerEpoch, List<ApiMessageAndVersion> records) {
        records.add(new ApiMessageAndVersion(new BrokerRegistrationChangeRecord().
            setBrokerId(brokerId).setBrokerEpoch(brokerEpoch).
            setFenced(BrokerRegistrationFencingChange.UNFENCE.value()),
            (short) 0));
        generateLeaderAndIsrUpdates("handleBrokerUnfenced", NO_LEADER, brokerId, NO_LEADER, records,
            brokersToIsrs.partitionsWithNoLeader());

        if (isDisklessManagedReplicasEnabled) {
            expandIsrForDisklessManagedPartitions(brokerId, records);
        }
    }

    // Full scan of all topics/partitions is acceptable: broker unfence is a rare state transition
    // (not a hot path) and the per-partition work is O(1) array membership checks.
    private void expandIsrForDisklessManagedPartitions(int brokerId, List<ApiMessageAndVersion> records) {
        int expanded = 0;
        for (TopicControlInfo topic : topics.values()) {
            if (!isDisklessTopic(topic.name)) continue;
            for (var entry : topic.parts.entrySet()) {
                int partitionId = entry.getKey();
                PartitionRegistration partition = entry.getValue();
                // Only born-diskless and phase-2 partitions (classicPrefixInRemoteStorage set)
                // qualify. In phase 1 or mid-switch (PENDING), classic records still exist only
                // in the replicas' local logs, so an unfenced replica is not necessarily complete
                // and earns ISR through AlterPartition instead.
                if (isClassicPrefixOnlyOnLocalDisks(partition)) continue;
                if (!Replicas.contains(partition.replicas, brokerId)) continue;
                if (Replicas.contains(partition.isr, brokerId)) continue;
                // Use PartitionChangeBuilder so that ELR is reconciled alongside the ISR
                // expansion — a raw PartitionChangeRecord setting only `isr` would leave any
                // populated ELR untouched, violating the ISR ∩ ELR = ∅ invariant (KIP-966).
                // The unfencing BrokerRegistrationChangeRecord has not been replayed yet, so accept
                // brokerId as leader. This elects it for a leaderless partition and when completing
                // a reassignment removes the current leader.
                IntPredicate isAcceptableLeader = r -> r == brokerId || clusterControl.isActive(r);
                Optional<ApiMessageAndVersion> record = new PartitionChangeBuilder(
                    partition,
                    topic.id,
                    partitionId,
                    leaderAcceptorFor(topic.name, partition, isAcceptableLeader),
                    featureControl.metadataVersionOrThrow(),
                    getTopicEffectiveMinIsr(topic.name),
                    featureControl.isElrFeatureEnabled()
                )
                    .setTargetIsr(Replicas.toList(Replicas.copyWith(partition.isr, brokerId)))
                    .setDefaultDirProvider(clusterDescriber)
                    .build();
                if (record.isPresent()) {
                    records.add(record.get());
                    expanded++;
                }
            }
        }
        if (expanded > 0) {
            log.info("handleBrokerUnfenced: expanded ISR for {} diskless managed partition(s) " +
                "to include broker {}", expanded, brokerId);
        }
    }

    /**
     * Generate the appropriate records to handle a broker starting a controlled shutdown.
     *
     * First, we create an BrokerRegistrationChangeRecord. Then, we remove this broker
     * from any ISR and elect new leaders for partitions led by this
     * broker.
     *
     * @param brokerId      The broker id.
     * @param brokerEpoch   The broker epoch.
     * @param records       The record list to append to.
     */
    void handleBrokerInControlledShutdown(int brokerId, long brokerEpoch, List<ApiMessageAndVersion> records) {
        if (!clusterControl.inControlledShutdown(brokerId)) {
            records.add(new ApiMessageAndVersion(new BrokerRegistrationChangeRecord().
                setBrokerId(brokerId).setBrokerEpoch(brokerEpoch).
                setInControlledShutdown(BrokerRegistrationInControlledShutdownChange.IN_CONTROLLED_SHUTDOWN.value()),
                (short) 1));
        }
        generateLeaderAndIsrUpdates("enterControlledShutdown[" + brokerId + "]",
            brokerId, NO_LEADER, NO_LEADER, records, brokersToIsrs.partitionsWithBrokerInIsr(brokerId));
    }

    /**
     * Create partition change records to remove replicas from any ISR or ELR for brokers when the shutdown is detected.
     *
     * @param brokerId           The broker id to be shut down.
     * @param isCleanShutdown    Whether the broker has a clean shutdown.
     * @param records            The record list to append to.
     */
    void handleBrokerShutdown(int brokerId, boolean isCleanShutdown, List<ApiMessageAndVersion> records) {
        if (featureControl.isElrFeatureEnabled() && !isCleanShutdown) {
            // ELR is enabled, generate unclean shutdown partition change records
            generateLeaderAndIsrUpdates("handleBrokerUncleanShutdown", NO_LEADER, NO_LEADER, brokerId, records,
                brokersToIsrs.partitionsWithBrokerInIsr(brokerId));
            generateLeaderAndIsrUpdates("handleBrokerUncleanShutdown", NO_LEADER, NO_LEADER, brokerId, records,
                brokersToElrs.partitionsWithBrokerInElr(brokerId));
        } else {
            // ELR is not enabled or if it is a clean shutdown, handle the shutdown as if the broker was fenced
            generateLeaderAndIsrUpdates("handleBrokerShutdown", brokerId, NO_LEADER, NO_LEADER, records,
                brokersToIsrs.partitionsWithBrokerInIsr(brokerId));
        }
    }

    /**
     * Generates the appropriate records to handle a list of directories being reported offline.
     *
     * If the reported directories include directories that were previously online, this includes
     * a BrokerRegistrationChangeRecord and any number of PartitionChangeRecord to update
     * leadership and ISR for partitions in those directories that were previously online.
     *
     * @param brokerId    The broker id.
     * @param brokerEpoch The broker epoch.
     * @param offlineDirs The list of directories that are offline.
     * @param records     The record list to append to.
     */
    void handleDirectoriesOffline(
        int brokerId,
        long brokerEpoch,
        List<Uuid> offlineDirs,
        List<ApiMessageAndVersion> records
    ) {
        BrokerRegistration registration = clusterControl.registration(brokerId);
        List<Uuid> newOfflineDirs = registration.directoryIntersection(offlineDirs);
        if (!newOfflineDirs.isEmpty()) {
            for (Uuid newOfflineDir : newOfflineDirs) {
                TimelineHashSet<TopicIdPartition> parts = directoriesToPartitions.get(newOfflineDir);
                Iterator<TopicIdPartition> iterator = (parts == null) ?
                        Collections.emptyIterator() : parts.iterator();
                generateLeaderAndIsrUpdates(
                        "handleDirectoriesOffline[" + brokerId + ":" + newOfflineDir + "]",
                        brokerId, NO_LEADER, NO_LEADER, records, iterator);
            }
            List<Uuid> newOnlineDirs = registration.directoryDifference(offlineDirs);
            records.add(new ApiMessageAndVersion(new BrokerRegistrationChangeRecord().
                    setBrokerId(brokerId).setBrokerEpoch(brokerEpoch).
                    setLogDirs(newOnlineDirs),
                    (short) 2));
            log.warn("Directories {} in broker {} marked offline, remaining directories: {}",
                    newOfflineDirs, brokerId, newOnlineDirs);
        }
    }

    /**
     * Generates the appropriate record to handle a list of directories that are cordoned.
     *
     * @param brokerId     The broker id.
     * @param brokerEpoch  The broker epoch.
     * @param cordonedDirs The list of directories that are cordoned.
     * @param records      The record list to append to.
     */
    void handleDirectoriesCordoned(
            int brokerId,
            long brokerEpoch,
            List<Uuid> cordonedDirs,
            List<ApiMessageAndVersion> records
    ) {
        // cordonedDirs is null until a broker has caught up with the latest metadata, so just ignore
        if (cordonedDirs == null) return;
        BrokerRegistration registration = clusterControl.registration(brokerId);
        boolean cordonedDirsChanged = registration.cordonedDirChanged(cordonedDirs);
        if (cordonedDirsChanged) {
            records.add(new ApiMessageAndVersion(new BrokerRegistrationChangeRecord().
                    setBrokerId(brokerId).setBrokerEpoch(brokerEpoch).
                    setCordonedLogDirs(cordonedDirs),
                    (short) 3));
            if (log.isDebugEnabled()) {
                log.debug("Directories {} in broker {} marked cordoned", cordonedDirs, brokerId);
            }
        }
    }

    ControllerResult<ElectLeadersResponseData> electLeaders(ElectLeadersRequestData request) {
        ElectionType electionType = electionType(request.electionType());
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        ElectLeadersResponseData response = new ElectLeadersResponseData();
        if (request.topicPartitions() == null) {
            // If topicPartitions is null, we try to elect a new leader for every partition.  There
            // are some obvious issues with this wire protocol.  For example, what if we have too
            // many partitions to fit the results in a single RPC?  This behavior should probably be
            // removed from the protocol.  For now, however, we have to implement this for
            // compatibility with the old controller.
            for (Entry<String, Uuid> topicEntry : topicsByName.entrySet()) {
                String topicName = topicEntry.getKey();
                ReplicaElectionResult topicResults =
                    new ReplicaElectionResult().setTopic(topicName);
                response.replicaElectionResults().add(topicResults);
                TopicControlInfo topic = topics.get(topicEntry.getValue());
                if (topic != null) {
                    for (int partitionId : topic.parts.keySet()) {
                        ApiError error = electLeader(topicName, partitionId, electionType, records);

                        // When electing leaders for all partitions, we do not return
                        // partitions which already have the desired leader.
                        if (error.error() != Errors.ELECTION_NOT_NEEDED) {
                            topicResults.partitionResult().add(new PartitionResult().
                                setPartitionId(partitionId).
                                setErrorCode(error.error().code()).
                                setErrorMessage(error.message()));
                        }
                    }
                }
            }
        } else {
            for (TopicPartitions topic : request.topicPartitions()) {
                ReplicaElectionResult topicResults =
                    new ReplicaElectionResult().setTopic(topic.topic());
                response.replicaElectionResults().add(topicResults);
                for (int partitionId : topic.partitions()) {
                    ApiError error = electLeader(topic.topic(), partitionId, electionType, records);
                    topicResults.partitionResult().add(new PartitionResult().
                        setPartitionId(partitionId).
                        setErrorCode(error.error().code()).
                        setErrorMessage(error.message()));
                }
            }
        }
        return ControllerResult.of(records, response);
    }

    private static ElectionType electionType(byte electionType) {
        try {
            return ElectionType.valueOf(electionType);
        } catch (IllegalArgumentException e) {
            throw new InvalidRequestException("Unknown election type " + (int) electionType);
        }
    }

    ApiError electLeader(String topic, int partitionId, ElectionType electionType,
                         List<ApiMessageAndVersion> records) {
        Uuid topicId = topicsByName.get(topic);
        if (topicId == null) {
            return new ApiError(UNKNOWN_TOPIC_OR_PARTITION,
                "No such topic as " + topic);
        }
        TopicControlInfo topicInfo = topics.get(topicId);
        if (topicInfo == null) {
            return new ApiError(UNKNOWN_TOPIC_OR_PARTITION,
                "No such topic id as " + topicId);
        }
        PartitionRegistration partition = topicInfo.parts.get(partitionId);
        if (partition == null) {
            return new ApiError(UNKNOWN_TOPIC_OR_PARTITION,
                "No such partition as " + topic + "-" + partitionId);
        }
        if ((electionType == ElectionType.PREFERRED && partition.hasPreferredLeader())
            || (electionType == ElectionType.UNCLEAN && partition.hasLeader())) {
            return new ApiError(Errors.ELECTION_NOT_NEEDED);
        }
        if (electionType == ElectionType.UNCLEAN && isClassicPrefixOnlyOnLocalDisks(partition)) {
            warnSkippingUncleanElectionForLocalClassicPrefix(topic, partitionId);
            return new ApiError(INVALID_REQUEST,
                "Cannot perform unclean leader election for partition " + topic + "-" + partitionId +
                " because it is switching to diskless and its classic prefix is not in remote storage yet.");
        }

        PartitionChangeBuilder.Election election = PartitionChangeBuilder.Election.PREFERRED;
        if (electionType == ElectionType.UNCLEAN) {
            election = PartitionChangeBuilder.Election.UNCLEAN;
        }
        Optional<ApiMessageAndVersion> record = new PartitionChangeBuilder(
            partition,
            topicId,
            partitionId,
            leaderAcceptorFor(topic, partition),
            featureControl.metadataVersionOrThrow(),
            getTopicEffectiveMinIsr(topic),
            featureControl.isElrFeatureEnabled()
        )
            .setElection(election)
            .setDefaultDirProvider(clusterDescriber)
            .build();
        if (record.isEmpty()) {
            if (electionType == ElectionType.PREFERRED) {
                return new ApiError(Errors.PREFERRED_LEADER_NOT_AVAILABLE);
            } else {
                return new ApiError(Errors.ELIGIBLE_LEADERS_NOT_AVAILABLE);
            }
        }
        records.add(record.get());
        return ApiError.NONE;
    }

    ControllerResult<BrokerHeartbeatReply> processBrokerHeartbeat(
        BrokerHeartbeatRequestData request,
        long registerBrokerRecordOffset
    ) {
        int brokerId = request.brokerId();
        long brokerEpoch = request.brokerEpoch();
        clusterControl.checkBrokerEpoch(brokerId, brokerEpoch);
        BrokerHeartbeatManager heartbeatManager = clusterControl.heartbeatManager();
        BrokerControlStates states = heartbeatManager.calculateNextBrokerState(brokerId,
            request, registerBrokerRecordOffset, () -> brokersToIsrs.hasLeaderships(brokerId));
        List<ApiMessageAndVersion> records = new ArrayList<>();
        if (states.current() != states.next()) {
            switch (states.next()) {
                case FENCED:
                case SHUTDOWN_NOW:
                    handleBrokerFenced(brokerId, records);
                    break;
                case UNFENCED:
                    handleBrokerUnfenced(brokerId, brokerEpoch, records);
                    break;
                case CONTROLLED_SHUTDOWN:
                    handleBrokerInControlledShutdown(brokerId, brokerEpoch, records);
                    break;
            }
        }
        heartbeatManager.touch(brokerId,
            states.next().fenced(),
            request.currentMetadataOffset());
        if (featureControl.metadataVersionOrThrow().isDirectoryAssignmentSupported()) {
            handleDirectoriesOffline(brokerId, brokerEpoch, request.offlineLogDirs(), records);
        }
        if (featureControl.metadataVersionOrThrow().isCordonedLogDirsSupported()) {
            handleDirectoriesCordoned(brokerId, brokerEpoch, request.cordonedLogDirs(), records);
        }
        boolean isCaughtUp = request.currentMetadataOffset() >= registerBrokerRecordOffset;
        BrokerHeartbeatReply reply = new BrokerHeartbeatReply(isCaughtUp,
                states.next().fenced(),
                states.next().inControlledShutdown(),
                states.next().shouldShutDown());
        return ControllerResult.of(records, reply);
    }

    /**
     * Process a broker heartbeat which has been sitting on the queue for too long, and has
     * expired. With default settings, this would happen after 1 second. We process expired
     * heartbeats by updating the lastSeenNs of the broker, so that the broker won't get fenced
     * incorrectly. However, we don't perform any state changes that we normally would, such as
     * unfencing a fenced broker, etc.
     */
    void processExpiredBrokerHeartbeat(BrokerHeartbeatRequestData request) {
        int brokerId = request.brokerId();
        clusterControl.checkBrokerEpoch(brokerId, request.brokerEpoch());
        clusterControl.heartbeatManager().touch(brokerId,
                clusterControl.brokerRegistrations().get(brokerId).fenced(),
                request.currentMetadataOffset());
        log.error("processExpiredBrokerHeartbeat: controller event queue overloaded. Timed out " +
                "heartbeat from broker {}.", brokerId);
    }

    public ControllerResult<Void> unregisterBroker(int brokerId) {
        BrokerRegistration registration = clusterControl.brokerRegistrations().get(brokerId);
        if (registration == null) {
            throw new BrokerIdNotRegisteredException("Broker ID " + brokerId +
                " is not currently registered");
        }
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        handleBrokerUnregistered(brokerId, registration.epoch(), records);
        return ControllerResult.of(records, null);
    }

    ControllerResult<Boolean> maybeFenceOneStaleBroker() {
        BrokerHeartbeatManager heartbeatManager = clusterControl.heartbeatManager();
        Optional<BrokerIdAndEpoch> idAndEpoch = heartbeatManager.tracker().maybeRemoveExpired();
        if (idAndEpoch.isEmpty()) {
            log.debug("No stale brokers found.");
            return ControllerResult.of(List.of(), false);
        }
        int id = idAndEpoch.get().id();
        long epoch = idAndEpoch.get().epoch();
        if (!clusterControl.brokerRegistrations().containsKey(id)) {
            log.info("Removing heartbeat tracker entry for unknown broker {} at epoch {}.",
                    id, epoch);
            heartbeatManager.remove(id);
            return ControllerResult.of(List.of(), true);
        } else if (clusterControl.brokerRegistrations().get(id).epoch() != epoch) {
            log.info("Removing heartbeat tracker entry for broker {} at previous epoch {}. " +
                "Current epoch is {}", id, epoch,
                clusterControl.brokerRegistrations().get(id).epoch());
            return ControllerResult.of(List.of(), true);
        }
        // Even though multiple brokers can go stale at a time, we will process
        // fencing one at a time so that the effect of fencing each broker is visible
        // to the system prior to processing the next one.
        log.info("Fencing broker {} at epoch {} because its session has timed out.", id, epoch);
        List<ApiMessageAndVersion> records = new ArrayList<>();
        handleBrokerFenced(id, records);
        heartbeatManager.fence(id);
        return ControllerResult.of(records, true);
    }

    boolean arePartitionLeadersImbalanced() {
        return !imbalancedPartitions.isEmpty();
    }

    boolean areSomePartitionsLeaderless() {
        return brokersToIsrs.partitionsWithNoLeader().hasNext();
    }

    /**
     * Attempt to elect a preferred leader for all topic partitions which have a leader that is not the preferred replica.
     *
     * The response() method in the return object is true if this method returned without electing all possible preferred replicas.
     * The quorum controller should reschedule this operation immediately if it is true.
     *
     * @return All of the election records and if there may be more available preferred replicas to elect as leader
     */
    ControllerResult<Boolean> maybeBalancePartitionLeaders() {
        List<ApiMessageAndVersion> records = new ArrayList<>();
        maybeTriggerLeaderChangeForPartitionsWithoutPreferredLeader(records, maxElectionsPerImbalance);
        return ControllerResult.of(records, records.size() >= maxElectionsPerImbalance);
    }

    void maybeTriggerLeaderChangeForPartitionsWithoutPreferredLeader(
        List<ApiMessageAndVersion> records,
        int maxElections
    ) {
        for (TopicIdPartition topicPartition : imbalancedPartitions) {
            if (records.size() >= maxElections) {
                return;
            }

            TopicControlInfo topic = topics.get(topicPartition.topicId());
            if (topic == null) {
                log.error("Skipping unknown imbalanced topic {}", topicPartition);
                continue;
            }

            if (!shouldTrackPreferredLeader(topic.name)) {
                continue;
            }

            PartitionRegistration partition = topic.parts.get(topicPartition.partitionId());
            if (partition == null) {
                log.error("Skipping unknown imbalanced partition {}", topicPartition);
                continue;
            }

            // Attempt to perform a preferred leader election.
            new PartitionChangeBuilder(
                partition,
                topicPartition.topicId(),
                topicPartition.partitionId(),
                leaderAcceptorFor(topic.name, partition),
                featureControl.metadataVersionOrThrow(),
                getTopicEffectiveMinIsr(topic.name),
                featureControl.isElrFeatureEnabled()
            )
                .setElection(PartitionChangeBuilder.Election.PREFERRED)
                .setDefaultDirProvider(clusterDescriber)
                .build().ifPresent(records::add);
        }
    }

    /**
     * Check if we can do an unclean election for partitions with no leader.
     *
     * The response() method in the return object is true if this method returned without electing all possible preferred replicas.
     * The quorum controller should reschedule this operation immediately if it is true.
     *
     * @return All of the election records and true if there may be more elections to be done.
     */
    ControllerResult<Boolean> maybeElectUncleanLeaders() {
        List<ApiMessageAndVersion> records = new ArrayList<>();
        maybeTriggerUncleanLeaderElectionForLeaderlessPartitions(records, maxElectionsPerImbalance);
        return ControllerResult.of(records, records.size() >= maxElectionsPerImbalance);
    }

    /**
     * Trigger unclean leader election for partitions without leader (visible for testing)
     *
     * @param records       The record list to append to.
     * @param maxElections  The maximum number of elections to perform.
     */
    void maybeTriggerUncleanLeaderElectionForLeaderlessPartitions(
            List<ApiMessageAndVersion> records,
            int maxElections
    ) {
        Iterator<TopicIdPartition> iterator = brokersToIsrs.partitionsWithNoLeader();
        while (iterator.hasNext() && records.size() < maxElections) {
            TopicIdPartition topicIdPartition = iterator.next();
            int partitionId = topicIdPartition.partitionId();
            TopicControlInfo topic = topics.get(topicIdPartition.topicId());
            PartitionRegistration partition = topic.parts.get(topicIdPartition.partitionId());
            if (configurationControl.uncleanLeaderElectionEnabledForTopic(topic.name)) {
                if (partition != null && isClassicPrefixOnlyOnLocalDisks(partition)) {
                    warnSkippingUncleanElectionForLocalClassicPrefix(topic.name, partitionId);
                    continue;
                }
                ApiError result = electLeader(topic.name, partitionId,
                        ElectionType.UNCLEAN, records);
                if (result.error().equals(Errors.NONE)) {
                    log.info("Triggering unclean leader election for offline partition {}-{}. {}",
                            topic.name, partitionId, logPartitionInfo(topic.parts.get(partitionId)));
                } else {
                    log.warn("Cannot trigger unclean leader election for offline partition {}-{}: {}. {}",
                            topic.name, partitionId, result.error(), logPartitionInfo(topic.parts.get(partitionId)));
                }
            } else if (log.isDebugEnabled()) {
                log.debug("Cannot trigger unclean leader election for offline partition {}-{} " +
                                "because unclean leader election is disabled for this topic. {}",
                        topic.name, partitionId, logPartitionInfo(topic.parts.get(partitionId)));
            }
        }
    }

    private static boolean isClassicPrefixOnlyOnLocalDisks(PartitionRegistration partition) {
        return partition.classicToDisklessStartOffset != PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET
            && !partition.classicPrefixInRemoteStorage;
    }

    private static boolean hasAnyPartitionWithLocalClassicPrefix(TopicControlInfo topicInfo) {
        return topicInfo.parts.values().stream().anyMatch(
            ReplicationControlManager::isClassicPrefixOnlyOnLocalDisks);
    }

    private void warnSkippingUncleanElectionForLocalClassicPrefix(String topicName, int partitionId) {
        log.warn("Skipping unclean leader election for partition {}-{} " +
                "because it is switching to diskless and its classic prefix is not in remote storage yet.",
            topicName, partitionId);
    }

    private static String logPartitionInfo(PartitionRegistration partition) {
        return String.format("(isr: %s, replicaSet: %s, partitionEpoch: %d, leaderEpoch: %d)",
            Arrays.toString(partition.isr), Arrays.toString(partition.replicas), partition.partitionEpoch,
            partition.leaderEpoch);
    }

    ControllerResult<List<CreatePartitionsTopicResult>> createPartitions(
        ControllerRequestContext context,
        List<CreatePartitionsTopic> topics
    ) {
        validateTotalNumberOfPartitions(topics);
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        List<CreatePartitionsTopicResult> results = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        for (CreatePartitionsTopic topic : topics) {
            ApiError apiError = ApiError.NONE;
            try {
                createPartitions(context, topic, records);
            } catch (ApiException e) {
                apiError = ApiError.fromThrowable(e);
            } catch (Exception e) {
                log.error("Unexpected createPartitions error for {}", topic, e);
                apiError = ApiError.fromThrowable(e);
            }
            results.add(new CreatePartitionsTopicResult().
                setName(topic.name()).
                setErrorCode(apiError.error().code()).
                setErrorMessage(apiError.message()));
        }
        return ControllerResult.atomicOf(records, results);
    }

    void createPartitions(ControllerRequestContext context,
                          CreatePartitionsTopic topic,
                          List<ApiMessageAndVersion> records) {
        Uuid topicId = topicsByName.get(topic.name());
        if (topicId == null) {
            throw new UnknownTopicOrPartitionException();
        }
        TopicControlInfo topicInfo = topics.get(topicId);
        if (topicInfo == null) {
            throw new UnknownTopicOrPartitionException();
        }
        if (topic.count() == topicInfo.parts.size()) {
            throw new InvalidPartitionsException("Topic already has " +
                topicInfo.parts.size() + " partition(s).");
        } else if (topic.count() < topicInfo.parts.size()) {
            throw new InvalidPartitionsException("The topic " + topic.name() + " currently " +
                "has " + topicInfo.parts.size() + " partition(s); " + topic.count() +
                " would not be an increase.");
        }
        int additional = topic.count() - topicInfo.parts.size();
        if (topic.assignments() != null) {
            if (topic.assignments().size() != additional) {
                throw new InvalidReplicaAssignmentException("Attempted to add " + additional +
                    " additional partition(s), but only " + topic.assignments().size() +
                    " assignment(s) were specified.");
            }
            if (isDisklessTopic(topic.name()) && !isDisklessManagedReplicasEnabled) {
                throw new InvalidReplicaAssignmentException(
                    "A manual partition assignment cannot be specified for diskless topics.");
            }
        }
        try {
            context.applyPartitionChangeQuota(additional); // check controller mutation quota
        } catch (ThrottlingQuotaExceededException e) {
            // log a message and rethrow the exception
            log.debug("Partition creation of {} partitions not allowed because quota is violated. Delay time: {}",
                additional, e.throttleTimeMs());
            throw e;
        }
        Iterator<PartitionRegistration> iterator = topicInfo.parts.values().iterator();
        if (!iterator.hasNext()) {
            throw new UnknownServerException("Invalid state: topic " + topic.name() +
                " appears to have no partitions.");
        }
        PartitionRegistration partitionInfo = iterator.next();
        if (partitionInfo.replicas.length > Short.MAX_VALUE) {
            throw new UnknownServerException("Invalid replication factor " +
                partitionInfo.replicas.length + ": expected a number equal to less than " +
                Short.MAX_VALUE);
        }
        short replicationFactor = (short) partitionInfo.replicas.length;
        int startPartitionId = topicInfo.parts.size();

        List<PartitionAssignment> partitionAssignments;
        List<List<Integer>> isrs;
        // For diskless (managed or not), ISR includes all replicas regardless of fenced state.
        // Data lives in object storage, so broker fencing doesn't affect data availability.
        boolean isDiskless = isDisklessTopic(topic.name());
        Predicate<Integer> brokerFilter = isDiskless
            ? x -> true
            : clusterControl::isActive;

        if (topic.assignments() != null) {
            partitionAssignments = new ArrayList<>();
            isrs = new ArrayList<>();
            for (int i = 0; i < topic.assignments().size(); i++) {
                List<Integer> replicas = topic.assignments().get(i).brokerIds();
                PartitionAssignment partitionAssignment = new PartitionAssignment(replicas, clusterDescriber);
                validateManualPartitionAssignment(partitionAssignment, OptionalInt.of(replicationFactor));
                partitionAssignments.add(partitionAssignment);
                // At least one active broker required for initial leader election
                if (replicas.stream().noneMatch(clusterControl::isActive)) {
                    throw new InvalidReplicaAssignmentException(
                        "All brokers specified in the manual partition assignment for " +
                            "partition " + (startPartitionId + i) + " are fenced or in controlled shutdown.");
                }
                List<Integer> isr = isDiskless
                    ? partitionAssignment.replicas().stream().sorted(activeFirstComparator()).toList()
                    : partitionAssignment.replicas().stream().filter(brokerFilter).toList();
                isrs.add(isr);
            }
        } else {
            partitionAssignments = clusterControl.replicaPlacer().place(
                new PlacementSpec(startPartitionId, additional, replicationFactor),
                clusterDescriber
            ).assignments();
            isrs = partitionAssignments.stream().map(PartitionAssignment::replicas).toList();
        }

        int partitionId = startPartitionId;
        for (int i = 0; i < partitionAssignments.size(); i++) {
            PartitionAssignment partitionAssignment = partitionAssignments.get(i);
            List<Integer> isr = isrs.get(i).stream().
                filter(brokerFilter).toList();
            // If the ISR is empty, it means that all brokers are fenced or
            // in controlled shutdown. To be consistent with the replica placer,
            // we reject the create topic request with INVALID_REPLICATION_FACTOR.
            if (isr.isEmpty()) {
                throw new InvalidReplicationFactorException(
                    "Unable to replicate the partition " + replicationFactor +
                        " time(s): All brokers are currently fenced or in controlled shutdown.");
            }
            records.add(buildPartitionRegistration(partitionAssignment, isr)
                .toRecord(topicId, partitionId, new ImageWriterOptions.Builder(featureControl.metadataVersionOrThrow()).
                        setEligibleLeaderReplicasEnabled(featureControl.isElrFeatureEnabled()).
                        build()));
            partitionId++;
        }
    }

    void validateManualPartitionAssignment(
        PartitionAssignment assignment,
        OptionalInt replicationFactor
    ) {
        if (assignment.replicas().isEmpty()) {
            throw new InvalidReplicaAssignmentException("The manual partition " +
                "assignment includes an empty replica list.");
        }
        List<Integer> sortedBrokerIds = new ArrayList<>(assignment.replicas());
        sortedBrokerIds.sort(Integer::compare);
        Integer prevBrokerId = null;
        for (Integer brokerId : sortedBrokerIds) {
            if (!clusterControl.brokerRegistrations().containsKey(brokerId)) {
                throw new InvalidReplicaAssignmentException("The manual partition " +
                    "assignment includes broker " + brokerId + ", but no such broker is " +
                    "registered.");
            }
            if (!clusterControl.brokerRegistrations().get(brokerId).hasUncordonedDirs()) {
                throw new InvalidReplicaAssignmentException("The manual partition " +
                    "assignment includes broker " + brokerId + ", but all its log directories are cordoned.");
            }
            if (brokerId.equals(prevBrokerId)) {
                throw new InvalidReplicaAssignmentException("The manual partition " +
                    "assignment includes the broker " + prevBrokerId + " more than " +
                    "once.");
            }
            prevBrokerId = brokerId;
        }
        if (replicationFactor.isPresent() &&
                sortedBrokerIds.size() != replicationFactor.getAsInt()) {
            throw new InvalidReplicaAssignmentException("The manual partition " +
                "assignment includes a partition with " + sortedBrokerIds.size() +
                " replica(s), but this is not consistent with previous " +
                "partitions, which have " + replicationFactor.getAsInt() + " replica(s).");
        }
    }

    /**
     * Iterate over a sequence of partitions and generate ISR/ELR changes and/or leader
     * changes if necessary.
     *
     * @param context           A human-readable context string used in log4j logging.
     * @param brokerToRemove    NO_LEADER if no broker is being removed; the ID of the
     *                          broker to remove from the ISR and leadership, otherwise.
     * @param brokerToAdd       NO_LEADER if no broker is being added; the ID of the
     *                          broker which is now eligible to be a leader, otherwise.
     * @param brokerWithUncleanShutdown
     *                          NO_LEADER if no broker has unclean shutdown; the ID of the
     *                          broker which is now removed from the ISR, ELR and
     *                          leadership, otherwise.
     * @param records           A list of records which we will append to.
     * @param iterator          The iterator containing the partitions to examine.
     */
    void generateLeaderAndIsrUpdates(String context,
                                     int brokerToRemove,
                                     int brokerToAdd,
                                     int brokerWithUncleanShutdown,
                                     List<ApiMessageAndVersion> records,
                                     Iterator<TopicIdPartition> iterator) {
        int oldSize = records.size();

        // If the caller passed a valid broker ID for brokerToAdd, rather than passing
        // NO_LEADER, that node will be considered an acceptable leader even if it is
        // currently fenced. This is useful when handling unfencing. The reason is that
        // while we're generating the records to handle unfencing, the ClusterControlManager
        // still shows the node as fenced.
        //
        // Similarly, if the caller passed a valid broker ID for brokerToRemove, rather
        // than passing NO_LEADER, that node will never be considered an acceptable leader.
        // This is useful when handling a newly fenced node. We also exclude brokerToRemove
        // from the target ISR, but we need to exclude it here too, to handle the case
        // where there is an unclean leader election which chooses a leader from outside
        // the ISR.
        //
        // If the caller passed a valid broker ID for brokerWithUncleanShutdown, rather than
        // passing NO_LEADER, this node should not be an acceptable leader. We also exclude
        // brokerWithUncleanShutdown from ELR and ISR.
        IntPredicate isAcceptableLeader =
            r -> (r != brokerToRemove && r != brokerWithUncleanShutdown)
                && (r == brokerToAdd || clusterControl.isActive(r));

        while (iterator.hasNext()) {
            TopicIdPartition topicIdPart = iterator.next();
            TopicControlInfo topic = topics.get(topicIdPart.topicId());
            if (topic == null) {
                throw new RuntimeException("Topic ID " + topicIdPart.topicId() +
                    " existed in isrMembers, but not in the topics map.");
            }
            PartitionRegistration partition = topic.parts.get(topicIdPart.partitionId());
            if (partition == null) {
                throw new RuntimeException("Partition " + topicIdPart +
                    " existed in isrMembers, but not in the partitions map.");
            }
            PartitionChangeBuilder builder = new PartitionChangeBuilder(
                partition,
                topicIdPart.topicId(),
                topicIdPart.partitionId(),
                leaderAcceptorFor(topic.name, partition, isAcceptableLeader),
                featureControl.metadataVersionOrThrow(),
                getTopicEffectiveMinIsr(topic.name),
                featureControl.isElrFeatureEnabled()
            );
            if (configurationControl.uncleanLeaderElectionEnabledForTopic(topic.name)) {
                if (isClassicPrefixOnlyOnLocalDisks(partition)) {
                    warnSkippingUncleanElectionForLocalClassicPrefix(topic.name, topicIdPart.partitionId());
                } else {
                    builder.setElection(PartitionChangeBuilder.Election.UNCLEAN);
                }
            }
            if (brokerWithUncleanShutdown != NO_LEADER) {
                builder.setUncleanShutdownReplicas(List.of(brokerWithUncleanShutdown));
            }

            // Note: if brokerToRemove and brokerWithUncleanShutdown were passed as NO_LEADER, this is a no-op (the new
            // target ISR will be the same as the old one).
            builder.setTargetIsr(Replicas.toList(
                Replicas.copyWithout(partition.isr, new int[] {brokerToRemove, brokerWithUncleanShutdown})));

            builder.setDefaultDirProvider(clusterDescriber)
                    .build().ifPresent(records::add);
        }
        if (records.size() != oldSize) {
            if (log.isDebugEnabled()) {
                StringBuilder bld = new StringBuilder();
                String prefix = "";
                for (ListIterator<ApiMessageAndVersion> iter = records.listIterator(oldSize);
                     iter.hasNext(); ) {
                    ApiMessageAndVersion apiMessageAndVersion = iter.next();
                    PartitionChangeRecord record = (PartitionChangeRecord) apiMessageAndVersion.message();
                    bld.append(prefix).append(topics.get(record.topicId()).name).append("-").
                        append(record.partitionId());
                    prefix = ", ";
                }
                log.debug("{}: changing partition(s): {}", context, bld);
            } else if (log.isInfoEnabled()) {
                log.info("{}: changing {} partition(s)", context, records.size() - oldSize);
            }
        }
    }

    ControllerResult<AlterPartitionReassignmentsResponseData>
            alterPartitionReassignments(AlterPartitionReassignmentsRequestData request) {
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        boolean allowRFChange = request.allowReplicationFactorChange();
        AlterPartitionReassignmentsResponseData result =
                new AlterPartitionReassignmentsResponseData().setErrorMessage(null)
                        .setAllowReplicationFactorChange(allowRFChange);
        int successfulAlterations = 0, totalAlterations = 0;
        for (ReassignableTopic topic : request.topics()) {
            // Legacy (unmanaged) diskless topics have their replication factor pinned (INK-193):
            // the reassignment path applies target replicas directly, so RF was never allowed to
            // change. With managed replicas enabled, a diskless topic has a real, user-defined
            // replica set with rack-aware placement, and because the data lives in object storage a
            // replica-set resize is immediate and safe (no inter-broker catch-up). Honor the
            // KIP-860 allow-RF-change flag for managed diskless topics, exactly like classic topics.
            // The resize is immediate only for born-diskless and phase-2 partitions; a phase-1
            // partition still has a classic prefix to replicate, so it stages the change (see
            // changePartitionReassignment).
            boolean rfChangeAllowedForTopic =
                !isDisklessTopic(topic.name()) || isDisklessManagedReplicasEnabled;
            boolean effectiveRFChange = allowRFChange && rfChangeAllowedForTopic;
            ReassignableTopicResponse topicResponse = new ReassignableTopicResponse().
                setName(topic.name());
            for (ReassignablePartition partition : topic.partitions()) {
                ApiError error = ApiError.NONE;
                try {
                    alterPartitionReassignment(topic.name(), partition, records, effectiveRFChange);
                    successfulAlterations++;
                } catch (Throwable e) {
                    log.info("Unable to alter partition reassignment for {}:{} because of an {} error: {}",
                            topic.name(), partition.partitionIndex(), e.getClass().getSimpleName(), e.getMessage());
                    error = ApiError.fromThrowable(e);
                }
                totalAlterations++;
                topicResponse.partitions().add(new ReassignablePartitionResponse().
                    setPartitionIndex(partition.partitionIndex()).
                    setErrorCode(error.error().code()).
                    setErrorMessage(error.message()));
            }
            result.responses().add(topicResponse);
        }
        log.info("Successfully altered {} out of {} partition reassignment(s).",
            successfulAlterations, totalAlterations);
        return ControllerResult.atomicOf(records, result);
    }

    void alterPartitionReassignment(String topicName,
                                    ReassignablePartition target,
                                    List<ApiMessageAndVersion> records,
                                    boolean allowRFChange) {
        Uuid topicId = topicsByName.get(topicName);
        if (topicId == null) {
            throw new UnknownTopicOrPartitionException("Unable to find a topic " +
                "named " + topicName + ".");
        }
        TopicControlInfo topicInfo = topics.get(topicId);
        if (topicInfo == null) {
            throw new UnknownTopicOrPartitionException("Unable to find a topic " +
                "with ID " + topicId + ".");
        }
        TopicIdPartition tp = new TopicIdPartition(topicId, target.partitionIndex());
        PartitionRegistration part = topicInfo.parts.get(target.partitionIndex());
        if (part == null) {
            throw new UnknownTopicOrPartitionException("Unable to find partition " +
                topicName + ":" + target.partitionIndex() + ".");
        }
        Optional<ApiMessageAndVersion> record;
        if (target.replicas() == null) {
            record = cancelPartitionReassignment(topicName, tp, part);
        } else {
            record = changePartitionReassignment(tp, part, target, allowRFChange);
        }
        record.ifPresent(records::add);
    }

    Optional<ApiMessageAndVersion> cancelPartitionReassignment(String topicName,
                                                               TopicIdPartition tp,
                                                               PartitionRegistration part) {
        if (!isReassignmentInProgress(part)) {
            throw new NoReassignmentInProgressException(NO_REASSIGNMENT_IN_PROGRESS.message());
        }
        PartitionReassignmentRevert revert = new PartitionReassignmentRevert(part);
        if (revert.unclean()) {
            if (!configurationControl.uncleanLeaderElectionEnabledForTopic(topicName)) {
                throw new InvalidReplicaAssignmentException("Unable to revert partition " +
                    "assignment for " + topicName + ":" + tp.partitionId() + " because " +
                    "it would require an unclean leader election.");
            }
            if (isClassicPrefixOnlyOnLocalDisks(part)) {
                throw new InvalidReplicaAssignmentException("Unable to revert partition " +
                    "assignment for " + topicName + ":" + tp.partitionId() + " because " +
                    "it would require an unclean leader election, and the partition is switching " +
                    "to diskless and its classic prefix is not in remote storage yet.");
            }
        }
        PartitionChangeBuilder builder = new PartitionChangeBuilder(
            part,
            tp.topicId(),
            tp.partitionId(),
            leaderAcceptorFor(topicName, part),
            featureControl.metadataVersionOrThrow(),
            getTopicEffectiveMinIsr(topicName),
            featureControl.isElrFeatureEnabled()
        );
        if (configurationControl.uncleanLeaderElectionEnabledForTopic(topicName)) {
            if (isClassicPrefixOnlyOnLocalDisks(part)) {
                warnSkippingUncleanElectionForLocalClassicPrefix(topicName, tp.partitionId());
            } else {
                builder.setElection(PartitionChangeBuilder.Election.UNCLEAN);
            }
        }
        return builder
            .setTargetIsr(revert.isr()).
            setTargetReplicas(revert.replicas()).
            setTargetRemoving(List.of()).
            setTargetAdding(List.of()).
            setDefaultDirProvider(clusterDescriber).
            build();
    }

    /**
     * Apply a given partition reassignment. In general a partition reassignment goes
     * through several stages:
     *
     * 1. Issue a PartitionChangeRecord adding all the new replicas to the partition's
     * main replica list, and setting removingReplicas and addingReplicas.
     *
     * 2. Wait for the partition to have an ISR that contains all the new replicas. Or
     * if there are no new replicas, wait until we have an ISR that contains at least one
     * replica that we are not removing.
     *
     * 3. Issue a second PartitionChangeRecord removing all removingReplicas from the
     * partitions' main replica list, and clearing removingReplicas and addingReplicas.
     *
     * After stage 3, the reassignment is done.
     *
     * Under some conditions, steps #1 and #2 can be skipped entirely since the ISR is
     * already suitable to progress to stage #3. For example, a partition reassignment
     * that merely rearranges existing replicas in the list can bypass step #1 and #2 and
     * complete immediately.
     *
     * @param tp                The topic id and partition id.
     * @param part              The existing partition info.
     * @param target            The target partition info.
     * @param allowRFChange     Validate if partition replication factor can change. KIP-860
     *
     * @return                  The ChangePartitionRecord for the new partition assignment,
     *                          or empty if no change is needed.
     */
    Optional<ApiMessageAndVersion> changePartitionReassignment(TopicIdPartition tp,
                                                               PartitionRegistration part,
                                                               ReassignablePartition target,
                                                               boolean allowRFChange) {
        // Check that the requested partition assignment is valid.
        PartitionAssignment currentAssignment = new PartitionAssignment(Replicas.toList(part.replicas), part::directory);
        PartitionAssignment targetAssignment = new PartitionAssignment(target.replicas(), clusterDescriber);

        validateManualPartitionAssignment(targetAssignment, OptionalInt.empty());
        if (!allowRFChange) {
            validatePartitionReplicationFactorUnchanged(part, target);
        }

        List<Integer> currentReplicas = Replicas.toList(part.replicas);
        PartitionReassignmentReplicas reassignment =
            new PartitionReassignmentReplicas(currentAssignment, targetAssignment);

        String topicName = topics.get(tp.topicId()).name;
        // Only born-diskless and phase-2 partitions (classicPrefixInRemoteStorage set) take the
        // one-step path. In phase 1, records below classicToDisklessStartOffset still live only on
        // the replicas' local disks, so a target replica is not interchangeable and earns ISR
        // through the staged path.
        boolean useOneStepReassignment = isDisklessTopic(topicName) && !isClassicPrefixOnlyOnLocalDisks(part);

        PartitionChangeBuilder builder = new PartitionChangeBuilder(
            part,
            tp.topicId(),
            tp.partitionId(),
            leaderAcceptorFor(topicName, part),
            featureControl.metadataVersionOrThrow(),
            getTopicEffectiveMinIsr(topicName),
            featureControl.isElrFeatureEnabled()
        );

        if (useOneStepReassignment) {
            // Diskless: data is in object storage, no replica sync needed.
            // Apply target replicas directly — skip the staged adding/removing process
            // (no addingReplicas/removingReplicas). This is safe because:
            //
            // 1. No offline risk: the reassignment is rejected if all target brokers are
            //    fenced (see activeIsr check below). As long as at least one target broker
            //    is active, PartitionChangeBuilder.electLeader() will elect it as leader
            //    since the leaderAcceptor above only requires isActive (no directory check).
            //
            // 2. Cache warming: new leaders start with a cold InklessMetadataView cache,
            //    which may cause higher fetch latency and increased object storage reads
            //    until the cache is populated. This is a transient effect — the architecture
            //    already assumes brokers are interchangeable since all data lives in object
            //    storage. A future optimization could pre-warm target brokers' caches before
            //    completing the reassignment.
            // A reassignment already in progress must be cleared even when the target equals the
            // current replicas, which include the replicas that reassignment was removing.
            if (!target.replicas().equals(currentReplicas) || PartitionReassignmentReplicas.isReassignmentInProgress(part)) {
                // Reject if no target broker is active (can't elect a leader).
                boolean anyActive = target.replicas().stream()
                    .anyMatch(clusterControl::isActive);
                if (!anyActive) {
                    throw new InvalidReplicaAssignmentException(
                        "None of the target replicas " + target.replicas() + " are active.");
                }
                // ISR = all replicas: data is in object storage, fencing doesn't affect availability.
                builder.setTargetReplicas(target.replicas());
                builder.setTargetIsr(target.replicas());
                // A phase-1 reassignment can survive the flag commit when an adding replica is fenced.
                // Drop its adding and removing replicas, or they would override the requested replicas.
                builder.setTargetAdding(List.of());
                builder.setTargetRemoving(List.of());
            }
        } else {
            if (!reassignment.replicas().equals(currentReplicas)) {
                builder.setTargetReplicas(reassignment.replicas());
            }
            if (isDisklessTopic(topicName)) {
                // Phase-1 partition retargeted while a reassignment is in flight. Reconcile the
                // inherited lists against the new target: a replica that is no longer requested must
                // leave adding, and a requested replica that hasn't caught up must stay in adding.
                List<Integer> adding = new ArrayList<>(reassignment.adding());
                for (int replica : part.addingReplicas) {
                    if (target.replicas().contains(replica) && !adding.contains(replica)) {
                        adding.add(replica);
                    }
                }
                builder.setTargetRemoving(reassignment.removing());
                builder.setTargetAdding(adding);
            } else {
                if (!reassignment.removing().isEmpty()) {
                    builder.setTargetRemoving(reassignment.removing());
                }
                if (!reassignment.adding().isEmpty()) {
                    builder.setTargetAdding(reassignment.adding());
                }
            }
        }
        return builder.setDefaultDirProvider(clusterDescriber).build();
    }

    ListPartitionReassignmentsResponseData listPartitionReassignments(
        List<ListPartitionReassignmentsTopics> topicList,
        long epoch
    ) {
        ListPartitionReassignmentsResponseData response =
            new ListPartitionReassignmentsResponseData().setErrorMessage(null);
        if (topicList == null) {
            // List all reassigning topics.
            for (Entry<Uuid, int[]> entry : reassigningTopics.entrySet(epoch)) {
                listReassigningTopic(response, entry.getKey(), Replicas.toList(entry.getValue()));
            }
        } else {
            // List the given topics.
            for (ListPartitionReassignmentsTopics topic : topicList) {
                Uuid topicId = topicsByName.get(topic.name(), epoch);
                if (topicId != null) {
                    listReassigningTopic(response, topicId, topic.partitionIndexes());
                }
            }
        }
        return response;
    }

    ControllerResult<AssignReplicasToDirsResponseData> handleAssignReplicasToDirs(AssignReplicasToDirsRequestData request) {
        if (!featureControl.metadataVersionOrThrow().isDirectoryAssignmentSupported()) {
            throw new UnsupportedVersionException("Directory assignment is not supported yet.");
        }
        int brokerId = request.brokerId();
        clusterControl.checkBrokerEpoch(brokerId, request.brokerEpoch());
        BrokerRegistration brokerRegistration = clusterControl.brokerRegistrations().get(brokerId);
        if (brokerRegistration == null) {
            throw new BrokerIdNotRegisteredException("Broker ID " + brokerId + " is not currently registered");
        }
        List<ApiMessageAndVersion> records = new ArrayList<>();
        AssignReplicasToDirsResponseData response = new AssignReplicasToDirsResponseData();
        Set<TopicIdPartition> leaderAndIsrUpdates = new HashSet<>();
        for (AssignReplicasToDirsRequestData.DirectoryData reqDir : request.directories()) {
            Uuid dirId = reqDir.id();
            boolean directoryIsOffline = !brokerRegistration.hasOnlineDir(dirId);
            AssignReplicasToDirsResponseData.DirectoryData resDir = new AssignReplicasToDirsResponseData.DirectoryData().setId(dirId);
            for (AssignReplicasToDirsRequestData.TopicData reqTopic : reqDir.topics()) {
                Uuid topicId = reqTopic.topicId();
                Errors topicError = Errors.NONE;
                TopicControlInfo topicInfo = this.topics.get(topicId);
                if (topicInfo == null) {
                    log.warn("AssignReplicasToDirsRequest from broker {} references unknown topic ID {}", brokerId, topicId);
                    topicError = Errors.UNKNOWN_TOPIC_ID;
                }
                AssignReplicasToDirsResponseData.TopicData resTopic = new AssignReplicasToDirsResponseData.TopicData().setTopicId(topicId);
                for (AssignReplicasToDirsRequestData.PartitionData reqPartition : reqTopic.partitions()) {
                    int partitionIndex = reqPartition.partitionIndex();
                    Errors partitionError = topicError;
                    if (topicError == Errors.NONE) {
                        String topicName = topicInfo.name;
                        PartitionRegistration partitionRegistration = topicInfo.parts.get(partitionIndex);
                        if (partitionRegistration == null) {
                            log.warn("AssignReplicasToDirsRequest from broker {} references unknown partition {}-{}", brokerId, topicName, partitionIndex);
                            partitionError = Errors.UNKNOWN_TOPIC_OR_PARTITION;
                        } else if (!Replicas.contains(partitionRegistration.replicas, brokerId)) {
                            log.warn("AssignReplicasToDirsRequest from broker {} references non assigned partition {}-{}", brokerId, topicName, partitionIndex);
                            partitionError = Errors.NOT_LEADER_OR_FOLLOWER;
                        } else {
                            Optional<ApiMessageAndVersion> partitionChangeRecord = new PartitionChangeBuilder(
                                    partitionRegistration,
                                    topicId,
                                    partitionIndex,
                                    leaderAcceptorFor(topicName, partitionRegistration),
                                    featureControl.metadataVersionOrThrow(),
                                    getTopicEffectiveMinIsr(topicName),
                                    featureControl.isElrFeatureEnabled()
                            )
                                    .setDirectory(brokerId, dirId)
                                    .setDefaultDirProvider(clusterDescriber)
                                    .build();
                            partitionChangeRecord.ifPresent(records::add);
                            if (directoryIsOffline) {
                                leaderAndIsrUpdates.add(new TopicIdPartition(topicId, partitionIndex));
                            }
                            if (log.isDebugEnabled()) {
                                log.debug("Broker {} assigned partition {}:{} to {} dir {}",
                                    brokerId, topics.get(topicId).name(), partitionIndex,
                                    directoryIsOffline ? "OFFLINE" : "ONLINE", dirId);
                            }
                        }
                    }
                    resTopic.partitions().add(new AssignReplicasToDirsResponseData.PartitionData().
                            setPartitionIndex(partitionIndex).
                            setErrorCode(partitionError.code()));
                }
                resDir.topics().add(resTopic);
            }
            response.directories().add(resDir);
        }
        if (!leaderAndIsrUpdates.isEmpty()) {
            generateLeaderAndIsrUpdates("offline-dir-assignment", brokerId, NO_LEADER, NO_LEADER, records, leaderAndIsrUpdates.iterator());
        }
        return ControllerResult.of(records, response);
    }

    private void listReassigningTopic(ListPartitionReassignmentsResponseData response,
                                      Uuid topicId,
                                      List<Integer> partitionIds) {
        TopicControlInfo topicInfo = topics.get(topicId);
        if (topicInfo == null) return;
        OngoingTopicReassignment ongoingTopic = new OngoingTopicReassignment().
            setName(topicInfo.name);
        for (int partitionId : partitionIds) {
            Optional<OngoingPartitionReassignment> ongoing =
                getOngoingPartitionReassignment(topicInfo, partitionId);
            ongoing.ifPresent(ongoingPartitionReassignment -> ongoingTopic.partitions().add(ongoingPartitionReassignment));
        }
        if (!ongoingTopic.partitions().isEmpty()) {
            response.topics().add(ongoingTopic);
        }
    }

    private Optional<OngoingPartitionReassignment>
            getOngoingPartitionReassignment(TopicControlInfo topicInfo, int partitionId) {
        PartitionRegistration partition = topicInfo.parts.get(partitionId);
        if (partition == null || !isReassignmentInProgress(partition)) {
            return Optional.empty();
        }
        return Optional.of(new OngoingPartitionReassignment().
            setAddingReplicas(Replicas.toList(partition.addingReplicas)).
            setRemovingReplicas(Replicas.toList(partition.removingReplicas)).
            setPartitionIndex(partitionId).
            setReplicas(Replicas.toList(partition.replicas)));
    }

    // Visible to test.
    int getTopicEffectiveMinIsr(String topicName) {
        String minIsrConfig = configurationControl.getTopicConfig(topicName, MIN_IN_SYNC_REPLICAS_CONFIG).value();
        int currentMinIsr = Integer.parseInt(minIsrConfig);
        Uuid topicId = topicsByName.get(topicName);
        int replicationFactor = topics.get(topicId).parts.get(0).replicas.length;
        return Math.min(currentMinIsr, replicationFactor);
    }

    /**
     * Updates the directory to partition mapping for a single partition.
     * Assignments to reserved directory IDs are ignored, since they cannot
     * be used for directories, there's no use in maintaining a set of
     * partitions assigned to them.
     */
    private void updatePartitionDirectories(
        Uuid topicId,
        int partitionId,
        Uuid[] previousDirectoryIds,
        Uuid[] newDirectoryIds
    ) {
        Objects.requireNonNull(topicId, "topicId cannot be null");
        TopicIdPartition topicIdPartition = new TopicIdPartition(topicId, partitionId);
        if (previousDirectoryIds != null) {
            for (Uuid dir : previousDirectoryIds) {
                if (!DirectoryId.reserved(dir)) {
                    TimelineHashSet<TopicIdPartition> partitions = directoriesToPartitions.get(dir);
                    if (partitions != null) {
                        partitions.remove(topicIdPartition);
                        if (partitions.isEmpty()) {
                            directoriesToPartitions.remove(dir);
                        }
                    }
                }
            }
        }
        if (newDirectoryIds != null) {
            for (Uuid dir : newDirectoryIds) {
                if (!DirectoryId.reserved(dir)) {
                    Set<TopicIdPartition> partitions = directoriesToPartitions.computeIfAbsent(dir,
                        __ -> new TimelineHashSet<>(snapshotRegistry, 0));
                    partitions.add(topicIdPartition);
                }
            }
        }
    }

    private void updatePartitionInfo(
        Uuid topicId,
        Integer partitionId,
        PartitionRegistration prevPartInfo,
        PartitionRegistration newPartInfo
    ) {
        HashSet<Integer> validationSet = new HashSet<>();
        Arrays.stream(newPartInfo.isr).forEach(validationSet::add);
        Arrays.stream(newPartInfo.elr).forEach(validationSet::add);
        if (validationSet.size() != newPartInfo.isr.length + newPartInfo.elr.length) {
            log.error("{}-{} has overlapping ISR={} and ELR={}", topics.get(topicId).name, partitionId,
                Arrays.toString(newPartInfo.isr), Arrays.toString(newPartInfo.elr));
        }
        brokersToIsrs.update(topicId, partitionId, prevPartInfo == null ? null : prevPartInfo.isr,
            newPartInfo.isr, prevPartInfo == null ? NO_LEADER : prevPartInfo.leader, newPartInfo.leader);
        brokersToElrs.update(topicId, partitionId, prevPartInfo == null ? null : prevPartInfo.elr,
            newPartInfo.elr);
    }

    private void validatePartitionReplicationFactorUnchanged(PartitionRegistration part,
                                                             ReassignablePartition target) {
        int currentReassignmentSetSize;
        if (isReassignmentInProgress(part)) {
            Set<Integer> set = new HashSet<>();
            for (int r : part.replicas) {
                set.add(r);
            }
            for (int r : part.addingReplicas) {
                set.add(r);
            }
            for (int r : part.removingReplicas) {
                set.remove(r);
            }
            currentReassignmentSetSize = set.size();
        } else {
            currentReassignmentSetSize = part.replicas.length;
        }
        if (currentReassignmentSetSize != target.replicas().size()) {
            throw new InvalidReplicationFactorException("The replication factor is changed from " +
                    currentReassignmentSetSize + " to " + target.replicas().size());
        }
    }

    /**
     * Per-resource precondition check for incremental AlterConfigs.
     * Validates that the resulting config does not violate diskless switch invariants.
     */
    ApiError validateClassicToDisklessSwitchPrecondition(
        ConfigResource resource,
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges
    ) {
        if (resource.type() != TOPIC) return ApiError.NONE;
        Map<String, Entry<OpType, String>> changes = configChanges.get(resource);
        if (changes == null) return ApiError.NONE;
        Map<String, String> topicOverrides = projectIncrementalOverrides(resource.name(), changes);
        return validateDisklessSwitchInvariants(resource.name(), topicOverrides);
    }

    /**
     * Per-resource precondition check for legacy AlterConfigs.
     * Validates that the resulting config does not violate diskless switch invariants.
     */
    ApiError validateClassicToDisklessSwitchPreconditionForLegacy(
        ConfigResource resource,
        Map<ConfigResource, Map<String, String>> newConfigs
    ) {
        if (resource.type() != TOPIC) return ApiError.NONE;
        Map<String, String> configs = newConfigs.get(resource);
        if (configs == null) return ApiError.NONE;
        Map<String, String> topicOverrides = new HashMap<>(configs);
        // Remove values that would be deleted, so that the validation uses the broker/cluster defaults.
        topicOverrides.values().removeIf(Objects::isNull);
        return validateDisklessSwitchInvariants(resource.name(), topicOverrides);
    }

    private Map<String, String> projectIncrementalOverrides(
        String topicName,
        Map<String, Entry<OpType, String>> changes
    ) {
        Map<String, String> projected = new HashMap<>(
            configurationControl.currentTopicConfig(topicName));
        for (Entry<String, Entry<OpType, String>> entry : changes.entrySet()) {
            Entry<OpType, String> change = entry.getValue();
            OpType op = change.getKey();
            if (op == OpType.SET) {
                projected.put(entry.getKey(), change.getValue());
            } else if (op == OpType.DELETE) {
                projected.remove(entry.getKey());
            }
        }
        return projected;
    }

    private ApiError validateDisklessSwitchInvariants(
        String topicName,
        Map<String, String> topicOverrides
    ) {
        Uuid topicId = topicsByName.get(topicName);
        if (topicId == null) return ApiError.NONE;
        TopicControlInfo topicInfo = topics.get(topicId);
        if (topicInfo == null) return ApiError.NONE;

        Map<String, ConfigEntry> effectiveTopicConfigs =
            configurationControl.computeEffectiveTopicConfigs(topicOverrides);
        boolean uncleanEnabled = Boolean.parseBoolean(
            effectiveTopicConfigs.get(UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG).value());
        // A topic that predates log.diskless.enable=true carries no override and resolves to the
        // cluster default, yet stays classic. Only a change to the override starts a switch.
        String currentOverride =
            configurationControl.currentTopicConfig(topicName).get(DISKLESS_ENABLE_CONFIG);
        String projectedOverride = topicOverrides.get(DISKLESS_ENABLE_CONFIG);
        boolean overrideChanged = !Objects.equals(currentOverride, projectedOverride);
        boolean disklessEnabled = projectedOverride != null
            ? Boolean.parseBoolean(projectedOverride)
            : defaultDisklessEnable;
        boolean hasLocalClassicPrefix = hasAnyPartitionWithLocalClassicPrefix(topicInfo);
        boolean initiatingSwitch = overrideChanged && disklessEnabled && !isDisklessTopic(topicName);

        // Unclean leader election is incompatible with diskless
        if (uncleanEnabled) {
            if (hasLocalClassicPrefix) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot enable unclean leader election for topic " + topicName +
                    ": topic is switching to diskless and its classic prefix is not in remote storage yet.");
            }
            if (initiatingSwitch) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "unclean leader election must be disabled.");
            }
        }

        // All partitions must be healthy to initiate a switch
        if (initiatingSwitch) {
            return validatePartitionsForSwitch(topicInfo);
        }

        return ApiError.NONE;
    }

    private ApiError validatePartitionsForSwitch(TopicControlInfo topicInfo) {
        String topicName = topicInfo.name;
        for (Entry<Integer, PartitionRegistration> partEntry : topicInfo.parts.entrySet()) {
            int partitionId = partEntry.getKey();
            PartitionRegistration partition = partEntry.getValue();

            if (!partition.hasLeader()) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " is offline (has no leader).");
            }

            if (partition.leaderRecoveryState == LeaderRecoveryState.RECOVERING) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " is recovering from an unclean leader election.");
            }

            if (isReassignmentInProgress(partition)) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " has a reassignment in progress.");
            }

            if (partition.elr.length > 0) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " has a non-empty ELR.");
            }

            if (partition.lastKnownElr.length > 0) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " has a non-empty last-known ELR.");
            }

            if (partition.isr.length < partition.replicas.length) {
                return new ApiError(INVALID_CONFIG,
                    "Cannot switch topic " + topicName + " to diskless: " +
                    "partition " + partitionId + " is under-replicated " +
                    "(ISR size " + partition.isr.length + " < replicas " + partition.replicas.length + ").");
            }
        }
        return ApiError.NONE;
    }

    /**
     * Mirror the topic-creation auto-enable (see {@link #maybeAddRemoteStorageEnableForConsolidation}) on the classic-to-diskless
     * switch: inject {@code remote.storage.enable=true} into the incremental AlterConfigs request before
     * validation.
     * Gating on the switch flag (not consolidation) makes {@code diskless.enable} imply
     * {@code remote.storage.enable} for every switch, so a switched topic is never untiered diskless
     * (it consolidates once consolidation is enabled).
     * The injected {@link ConfigRecord} then co-commits atomically with the {@code diskless.enable}
     * record and the PENDING {@link PartitionChangeRecord}s, and validation runs on the augmented
     * request (fail-fast on an invalid switch, e.g. compacted topic).
     *
     * <p>No-op when the switch is not allowed, the topic is not switching, or remote storage is already on.
     * The returned map shares untouched inner maps by reference and copies only the ones it augments;
     * callers must not mutate the shared inner maps.
     */
    Map<ConfigResource, Map<String, Entry<OpType, String>>> maybeAddRemoteStorageEnableForSwitch(
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges
    ) {
        if (!isDisklessAllowFromClassicEnabled) return configChanges;
        Map<ConfigResource, Map<String, Entry<OpType, String>>> augmented = null;
        for (Entry<ConfigResource, Map<String, Entry<OpType, String>>> configEntry : configChanges.entrySet()) {
            ConfigResource resource = configEntry.getKey();
            Map<String, Entry<OpType, String>> changes = configEntry.getValue();
            if (resource.type() != TOPIC) continue;
            if (!isSettingConfigToTrue(changes, DISKLESS_ENABLE_CONFIG)) continue;
            if (isDisklessTopic(resource.name())) continue;
            Entry<OpType, String> rsOp = changes.get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            // Keep an explicit SET value: true is redundant, false is left for validation to reject.
            // A DELETE or null-valued SET would strip the override, so treat it as absent and inject.
            if (rsOp != null && rsOp.getKey() == SET && rsOp.getValue() != null) continue;
            // Skip a topic already tiered — unless the op above would wipe that override.
            if (rsOp == null && isRemoteStorageEnabledForTopic(resource.name())) continue;
            if (augmented == null) augmented = new HashMap<>(configChanges);
            Map<String, Entry<OpType, String>> newChanges = new HashMap<>(changes);
            newChanges.put(REMOTE_LOG_STORAGE_ENABLE_CONFIG, new SimpleImmutableEntry<>(SET, "true"));
            augmented.put(resource, newChanges);
        }
        return augmented == null ? configChanges : augmented;
    }

    /**
     * Counterpart of {@link #maybeAddRemoteStorageEnableForSwitch} for the <em>legacy AlterConfigs API</em>
     * (full config maps, not per-key ops). A switch is always an explicit {@code diskless.enable=true};
     * an omission is rejected up front by {@link ConfigurationControlManager}, so there is no implicit
     * revert-to-default switch.
     *
     * <p>Here the full-map replace implicitly deletes any omitted key, so {@code remote.storage.enable=true}
     * is injected whenever it is not an explicit non-null value.
     * Adding it for an untiered topic and re-pinning it for a tiered one (where the value is unchanged,
     * so no record is written; the key is only kept out of the implicit-delete set).
     */
    Map<ConfigResource, Map<String, String>> maybeAddRemoteStorageEnableForLegacyAlterConfigs(
        Map<ConfigResource, Map<String, String>> newConfigs
    ) {
        if (!isDisklessAllowFromClassicEnabled) return newConfigs;
        Map<ConfigResource, Map<String, String>> augmented = null;
        for (Entry<ConfigResource, Map<String, String>> configEntry : newConfigs.entrySet()) {
            ConfigResource resource = configEntry.getKey();
            Map<String, String> configs = configEntry.getValue();
            if (!isSwitchingToDisklessViaLegacyAlterConfigs(resource, configs)) continue;
            // Keep an explicit non-null value (false is left for validation to reject); an omitted or
            // null-valued key would strip the override on the full-map replace, so inject true.
            if (configs.get(REMOTE_LOG_STORAGE_ENABLE_CONFIG) != null) continue;
            if (augmented == null) augmented = new HashMap<>(newConfigs);
            Map<String, String> newCfg = new HashMap<>(configs);
            newCfg.put(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true");
            augmented.put(resource, newCfg);
        }
        return augmented == null ? newConfigs : augmented;
    }

    private boolean isSwitchingToDisklessViaLegacyAlterConfigs(ConfigResource resource, Map<String, String> configs) {
        if (resource.type() != TOPIC) return false;
        if (isDisklessTopic(resource.name())) return false;
        // Only an explicit diskless.enable=true is a switch; an omitted key is rejected upstream.
        return Boolean.parseBoolean(configs.get(DISKLESS_ENABLE_CONFIG));
    }

    private boolean isRemoteStorageEnabledForTopic(String topicName) {
        return Boolean.parseBoolean(
            configurationControl.currentTopicConfig(topicName)
                .getOrDefault(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false"));
    }

    /**
     * For every topic whose {@code diskless.enable} flips from {@code false} to {@code true},
     * emit a {@link PartitionChangeRecord} per partition marking
     * {@code classicToDisklessStartOffset = CLASSIC_TO_DISKLESS_SWITCH_PENDING} (-2).
     * These records MUST be committed atomically with the {@code diskless.enable=true} {@link ConfigRecord}.
     * Brokers rely on seeing both in the same {@code MetadataDelta} to seal the local leader before
     * any produce hits the classic log and to register the partition for diskless log initialization.
     */
    List<ApiMessageAndVersion> markClassicToDisklessSwitchStarted(
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges,
        Map<ConfigResource, ApiError> configResults
    ) {
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        for (Entry<ConfigResource, Map<String, Entry<OpType, String>>> configEntry : configChanges.entrySet()) {
            ConfigResource resource = configEntry.getKey();
            if (resource.type() != TOPIC) continue;
            if (!isSettingConfigToTrue(configEntry.getValue(), DISKLESS_ENABLE_CONFIG)) continue;
            // Skip topics whose config change failed
            ApiError error = configResults.get(resource);
            if (error != null && error != ApiError.NONE) continue;
            // Skip topics that are already diskless
            if (isDisklessTopic(resource.name())) continue;

            Uuid topicId = topicsByName.get(resource.name());
            if (topicId == null) continue;
            TopicControlInfo topicInfo = topics.get(topicId);
            if (topicInfo == null) continue;

            int sizeBefore = records.size();
            for (Entry<Integer, PartitionRegistration> partEntry : topicInfo.parts.entrySet()) {
                PartitionRegistration partition = partEntry.getValue();
                if (partition.classicToDisklessStartOffset == PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET) {
                    if (partition.leader == NO_LEADER) {
                        log.warn("Partition {}-{} has no leader; classic-to-diskless switch will " +
                            "remain pending until a leader is elected", topicInfo.name, partEntry.getKey());
                    }
                    PartitionChangeRecord record = new PartitionChangeRecord()
                        .setTopicId(topicInfo.id)
                        .setPartitionId(partEntry.getKey())
                        .setLeader(partition.leader); // Force leader epoch bump to trigger makeLeader on broker
                    record.unknownTaggedFields().add(
                        InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                            PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
                    records.add(new ApiMessageAndVersion(record, (short) 0));
                }
            }
            log.info("Marked {} partition(s) for topic {} as classic-to-diskless switch pending",
                records.size() - sizeBefore, topicInfo.name);
        }
        return records;
    }

    /**
     * Legacy AlterConfigs provides complete config maps rather than per-key operations.
     * Adapt that input and reuse {@link #markClassicToDisklessSwitchStarted(Map, Map)}
     * so both legacy and incremental alter configs emit the same switch-pending records.
     */
    List<ApiMessageAndVersion> markClassicToDisklessSwitchStartedForLegacyAlterConfigs(
        Map<ConfigResource, Map<String, String>> newConfigs,
        Map<ConfigResource, ApiError> configResults
    ) {
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges = new HashMap<>();
        for (Entry<ConfigResource, Map<String, String>> entry : newConfigs.entrySet()) {
            ConfigResource resource = entry.getKey();
            Map<String, String> configs = entry.getValue();
            // A switch is only ever an explicit diskless.enable=true. An omitted diskless.enable is
            // rejected up front by ConfigurationControlManager (the legacy omission would implicitly
            // delete the override), so there is no implicit revert-to-default switch to mark here.
            String disklessEnable = configs.get(DISKLESS_ENABLE_CONFIG);
            if (disklessEnable != null) {
                configChanges.put(resource, Map.of(
                    DISKLESS_ENABLE_CONFIG,
                    new SimpleImmutableEntry<>(SET, disklessEnable)
                ));
            }
        }
        return markClassicToDisklessSwitchStarted(configChanges, configResults);
    }

    /**
     * For every already-diskless topic whose {@code remote.storage.enable} flips to {@code true}
     * while cluster consolidation is on, emit a {@link PartitionChangeRecord} per partition that
     * re-sets the current leader. Brokers treat that as a leader-epoch bump and re-enter
     * become-leader, which creates the local log (born-diskless) or re-runs the reconciler
     * (switched partitions that were {@code Failed} with remote storage off) and arms consolidation.
     * These records MUST be committed atomically with the {@code remote.storage.enable=true}
     * {@link ConfigRecord}.
     * No-op when consolidation is off, the topic is not already diskless, remote storage is
     * already on, or the config change failed. A classic topic that is switching to diskless in
     * the same request is handled by {@link #markClassicToDisklessSwitchStarted}.
     */
    List<ApiMessageAndVersion> markConsolidationStarted(
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges,
        Map<ConfigResource, ApiError> configResults
    ) {
        if (!isDisklessRemoteStorageConsolidationEnabled) {
            return List.of();
        }
        List<ApiMessageAndVersion> records = BoundedList.newArrayBacked(MAX_RECORDS_PER_USER_OP);
        for (Entry<ConfigResource, Map<String, Entry<OpType, String>>> configEntry : configChanges.entrySet()) {
            ConfigResource resource = configEntry.getKey();
            if (resource.type() != TOPIC) continue;
            if (!isSettingConfigToTrue(configEntry.getValue(), REMOTE_LOG_STORAGE_ENABLE_CONFIG)) continue;
            ApiError error = configResults.get(resource);
            if (error != null && error != ApiError.NONE) continue;
            if (!isDisklessTopic(resource.name())) continue;
            if (isRemoteStorageEnabledForTopic(resource.name())) continue;

            Uuid topicId = topicsByName.get(resource.name());
            if (topicId == null) continue;
            TopicControlInfo topicInfo = topics.get(topicId);
            if (topicInfo == null) continue;

            int sizeBefore = records.size();
            for (Entry<Integer, PartitionRegistration> partEntry : topicInfo.parts.entrySet()) {
                PartitionRegistration partition = partEntry.getValue();
                if (partition.leader == NO_LEADER) {
                    log.warn("Partition {}-{} has no leader; consolidation start waits until a leader is elected",
                        topicInfo.name, partEntry.getKey());
                }
                PartitionChangeRecord record = new PartitionChangeRecord()
                    .setTopicId(topicInfo.id)
                    .setPartitionId(partEntry.getKey())
                    .setLeader(partition.leader); // Force leader epoch bump to trigger makeLeader on broker
                records.add(new ApiMessageAndVersion(record, (short) 0));
            }
            log.info("Bumped leader epoch on {} partition(s) of topic {} to start consolidation",
                records.size() - sizeBefore, topicInfo.name);
        }
        return records;
    }

    /**
     * Legacy AlterConfigs provides complete config maps rather than per-key operations.
     * Adapt that input and reuse {@link #markConsolidationStarted(Map, Map)}
     * so both legacy and incremental alter configs emit the same epoch-bump records.
     */
    List<ApiMessageAndVersion> markConsolidationStartedForLegacyAlterConfigs(
        Map<ConfigResource, Map<String, String>> newConfigs,
        Map<ConfigResource, ApiError> configResults
    ) {
        Map<ConfigResource, Map<String, Entry<OpType, String>>> configChanges = new HashMap<>();
        for (Entry<ConfigResource, Map<String, String>> entry : newConfigs.entrySet()) {
            ConfigResource resource = entry.getKey();
            String remoteEnable = entry.getValue().get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            if (remoteEnable != null) {
                configChanges.put(resource, Map.of(
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG,
                    new SimpleImmutableEntry<>(SET, remoteEnable)
                ));
            }
        }
        return markConsolidationStarted(configChanges, configResults);
    }

    private static boolean isSettingConfigToTrue(Map<String, Entry<OpType, String>> changes, String configKey) {
        Entry<OpType, String> change = changes.get(configKey);
        return change != null && change.getKey() == SET && Boolean.parseBoolean(change.getValue());
    }

    private boolean isDisklessTopic(String topicName) {
        return Boolean.parseBoolean(
            configurationControl.currentTopicConfig(topicName)
                .getOrDefault(DISKLESS_ENABLE_CONFIG, "false"));
    }

    private record IneligibleReplica(int replicaId, String reason) {

        @Override
        public String toString() {
            return replicaId + " (" + reason + ")";
        }
    }

    // Classic topics always participate in preferred leader balancing. Diskless topics only
    // participate when the managed-replicas flag is enabled — without it, the metadata
    // transformer handles leader routing and there's no multi-replica leadership to balance.
    private boolean shouldTrackPreferredLeader(String topicName) {
        return !isDisklessTopic(topicName) || isDisklessManagedReplicasEnabled;
    }

    // Active brokers sort first so buildPartitionRegistration picks an active leader via isr.get(0).
    private Comparator<Integer> activeFirstComparator() {
        return Comparator.comparingInt(b -> clusterControl.isActive(b) ? 0 : 1);
    }

    /**
     * Returns the leader acceptor for the partition. Born-diskless partitions and switched
     * partitions whose classic prefix is in remote storage skip the directory-liveness check
     * because they don't rely on local storage.
     */
    private IntPredicate leaderAcceptorFor(String topicName, PartitionRegistration partition) {
        return isDisklessTopic(topicName) && !isClassicPrefixOnlyOnLocalDisks(partition)
            ? clusterControl::isActive
            : new LeaderAcceptor(clusterControl, partition);
    }

    private IntPredicate leaderAcceptorFor(String topicName, PartitionRegistration partition, IntPredicate isAcceptableLeader) {
        return isDisklessTopic(topicName) && !isClassicPrefixOnlyOnLocalDisks(partition)
            ? isAcceptableLeader
            : new LeaderAcceptor(clusterControl, partition, isAcceptableLeader);
    }

    private static final class LeaderAcceptor implements IntPredicate {
        private final ClusterControlManager clusterControl;
        private final PartitionRegistration partition;
        private final IntPredicate isAcceptableLeader;

        private LeaderAcceptor(ClusterControlManager clusterControl, PartitionRegistration partition) {
            this(clusterControl, partition, clusterControl::isActive);
        }

        private LeaderAcceptor(ClusterControlManager clusterControl, PartitionRegistration partition, IntPredicate isAcceptableLeader) {
            this.clusterControl = clusterControl;
            this.partition = partition;
            this.isAcceptableLeader = isAcceptableLeader;
        }

        @Override
        public boolean test(int brokerId) {
            if (!isAcceptableLeader.test(brokerId)) {
                return false;
            }
            Uuid replicaDirectory = partition.directory(brokerId);
            return clusterControl.hasOnlineDir(brokerId, replicaDirectory);
        }
    }
}
