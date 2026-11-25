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

package org.apache.kafka.metadata;

import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidReplicaDirectoriesException;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.requests.LeaderAndIsrRequest;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.server.common.ApiMessageAndVersion;

import org.slf4j.Logger;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

import static org.apache.kafka.metadata.LeaderConstants.NO_LEADER_CHANGE;


public class PartitionRegistration {

    /**
     * A builder class which creates a PartitionRegistration.
     */
    public static class Builder {
        private int[] replicas;
        private Uuid[] directories;
        private int[] isr;
        private int[] removingReplicas = Replicas.NONE;
        private int[] addingReplicas = Replicas.NONE;
        private int[] elr = Replicas.NONE;
        private int[] lastKnownElr = Replicas.NONE;
        private Integer leader;
        private LeaderRecoveryState leaderRecoveryState;
        private Integer leaderEpoch;
        private Integer partitionEpoch;
        private long classicToDisklessStartOffset = -1L;
        private List<InitDisklessLogFields.ProducerStateEntry> disklessProducerStates = List.of();
        private int disklessLeaderEpoch = NO_DISKLESS_LEADER_EPOCH;
        private boolean classicPrefixInRemoteStorage;
        private int lastClassicLeaderEpoch = NO_LAST_CLASSIC_LEADER_EPOCH;
        private int initialDisklessLeaderEpoch = NO_DISKLESS_LEADER_EPOCH;

        public Builder setReplicas(int[] replicas) {
            this.replicas = replicas;
            return this;
        }

        public Builder setDirectories(Uuid[] directories) {
            this.directories = directories;
            return this;
        }

        public Builder setIsr(int[] isr) {
            this.isr = isr;
            return this;
        }

        public Builder setRemovingReplicas(int[] removingReplicas) {
            this.removingReplicas = removingReplicas;
            return this;
        }

        public Builder setAddingReplicas(int[] addingReplicas) {
            this.addingReplicas = addingReplicas;
            return this;
        }

        public Builder setElr(int[] elr) {
            this.elr = elr;
            return this;
        }

        public Builder setLastKnownElr(int[] lastKnownElr) {
            this.lastKnownElr = lastKnownElr;
            return this;
        }

        public Builder setLeader(Integer leader) {
            this.leader = leader;
            return this;
        }

        public Builder setLeaderRecoveryState(LeaderRecoveryState leaderRecoveryState) {
            this.leaderRecoveryState = leaderRecoveryState;
            return this;
        }

        public Builder setLeaderEpoch(Integer leaderEpoch) {
            this.leaderEpoch = leaderEpoch;
            return this;
        }

        public Builder setPartitionEpoch(Integer partitionEpoch) {
            this.partitionEpoch = partitionEpoch;
            return this;
        }

        public Builder setClassicToDisklessStartOffset(long classicToDisklessStartOffset) {
            this.classicToDisklessStartOffset = classicToDisklessStartOffset;
            return this;
        }

        public Builder setDisklessProducerStates(List<InitDisklessLogFields.ProducerStateEntry> disklessProducerStates) {
            this.disklessProducerStates = disklessProducerStates;
            return this;
        }

        public Builder setDisklessLeaderEpoch(int disklessLeaderEpoch) {
            this.disklessLeaderEpoch = disklessLeaderEpoch;
            return this;
        }

        public Builder setClassicPrefixInRemoteStorage(boolean classicPrefixInRemoteStorage) {
            this.classicPrefixInRemoteStorage = classicPrefixInRemoteStorage;
            return this;
        }

        public Builder setLastClassicLeaderEpoch(int lastClassicLeaderEpoch) {
            this.lastClassicLeaderEpoch = lastClassicLeaderEpoch;
            return this;
        }

        public Builder setInitialDisklessLeaderEpoch(int initialDisklessLeaderEpoch) {
            this.initialDisklessLeaderEpoch = initialDisklessLeaderEpoch;
            return this;
        }

        public PartitionRegistration build() {
            if (replicas == null) {
                throw new IllegalStateException("You must set replicas.");
            } else if (directories == null) {
                throw new IllegalStateException("You must set directories.");
            } else if (directories.length != replicas.length) {
                throw new IllegalStateException("The lengths for replicas and directories do not match.");
            } else if (isr == null) {
                throw new IllegalStateException("You must set isr.");
            } else if (removingReplicas == null) {
                throw new IllegalStateException("You must set removing replicas.");
            } else if (addingReplicas == null) {
                throw new IllegalStateException("You must set adding replicas.");
            } else if (leader == null) {
                throw new IllegalStateException("You must set leader.");
            } else if (leaderRecoveryState == null) {
                throw new IllegalStateException("You must set leader recovery state.");
            } else if (leaderEpoch == null) {
                throw new IllegalStateException("You must set leader epoch.");
            } else if (partitionEpoch == null) {
                throw new IllegalStateException("You must set partition epoch.");
            } else if (elr == null) {
                throw new IllegalStateException("You must set ELR.");
            } else if (lastKnownElr == null) {
                throw new IllegalStateException("You must set last known elr.");
            }

            return new PartitionRegistration(
                replicas,
                directories,
                isr,
                removingReplicas,
                addingReplicas,
                leader,
                leaderRecoveryState,
                leaderEpoch,
                partitionEpoch,
                elr,
                lastKnownElr,
                classicToDisklessStartOffset,
                disklessProducerStates,
                disklessLeaderEpoch,
                classicPrefixInRemoteStorage,
                lastClassicLeaderEpoch,
                initialDisklessLeaderEpoch
            );
        }
    }

    public static final long NO_CLASSIC_TO_DISKLESS_START_OFFSET = -1L;
    public static final long CLASSIC_TO_DISKLESS_SWITCH_PENDING = -2L;
    // Sentinel for a partition that has no captured diskless leader epoch (never switched, born-diskless,
    // or switch still pending). A real diskless leader epoch is always >= 0.
    public static final int NO_DISKLESS_LEADER_EPOCH = -1;
    // Sentinel for a partition without a recorded epoch of the record at seal - 1: not in phase 2, an empty
    // classic prefix, a prefix that retention removed before phase 2, or a flag or snapshot from a node that
    // doesn't know the field.
    public static final int NO_LAST_CLASSIC_LEADER_EPOCH = -1;

    public final int[] replicas;
    public final Uuid[] directories;
    public final int[] isr;
    public final int[] removingReplicas;
    public final int[] addingReplicas;
    public final int[] elr;
    public final int[] lastKnownElr;
    public final int leader;
    public final LeaderRecoveryState leaderRecoveryState;
    public final int leaderEpoch;
    public final int partitionEpoch;
    public final long classicToDisklessStartOffset;
    public final List<InitDisklessLogFields.ProducerStateEntry> disklessProducerStates;
    public final int disklessLeaderEpoch;
    public final boolean classicPrefixInRemoteStorage;
    public final int lastClassicLeaderEpoch;
    // The diskless leader epoch of the seal commit, or NO_DISKLESS_LEADER_EPOCH for a partition that never
    // switched or that switched before the registration kept this value.
    public final int initialDisklessLeaderEpoch;

    public static boolean electionWasUnclean(byte leaderRecoveryState) {
        return leaderRecoveryState == LeaderRecoveryState.RECOVERING.value();
    }

    private static List<Uuid> checkDirectories(PartitionRecord record) {
        if (record.directories() != null && !record.directories().isEmpty() && record.replicas().size() != record.directories().size()) {
            throw new InvalidReplicaDirectoriesException(record);
        }
        return record.directories();
    }

    private static List<Uuid> checkDirectories(PartitionChangeRecord record) {
        if (record.replicas() != null && record.directories() != null && !record.directories().isEmpty() && record.replicas().size() != record.directories().size()) {
            throw new InvalidReplicaDirectoriesException(record);
        }
        return record.directories();
    }

    private static boolean migratingDirectories(Uuid[] directories) {
        if (directories == null) {
            return true;
        }
        for (Uuid directory : directories) {
            if (!DirectoryId.MIGRATING.equals(directory)) {
                return false;
            }
        }
        return true;
    }

    private static Uuid[] defaultToMigrating(Uuid[] directories, int numReplicas) {
        if (migratingDirectories(directories)) {
            return DirectoryId.migratingArray(numReplicas);
        }
        return directories;
    }

    public PartitionRegistration(PartitionRecord record) {
        this(Replicas.toArray(record.replicas()),
            defaultToMigrating(Uuid.toArray(checkDirectories(record)), record.replicas().size()),
            Replicas.toArray(record.isr()),
            Replicas.toArray(record.removingReplicas()),
            Replicas.toArray(record.addingReplicas()),
            record.leader(),
            LeaderRecoveryState.of(record.leaderRecoveryState()),
            record.leaderEpoch(),
            record.partitionEpoch(),
            Replicas.toArray(record.eligibleLeaderReplicas()),
            Replicas.toArray(record.lastKnownElr()),
            InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()),
            InitDisklessLogFields.decodeProducerStates(record.unknownTaggedFields()),
            InitDisklessLogFields.decodeDisklessLeaderEpoch(record.unknownTaggedFields()),
            InitDisklessLogFields.decodeClassicPrefixInRemoteStorage(record.unknownTaggedFields()),
            InitDisklessLogFields.decodeLastClassicLeaderEpoch(record.unknownTaggedFields()),
            InitDisklessLogFields.decodeInitialDisklessLeaderEpoch(record.unknownTaggedFields()));
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private PartitionRegistration(int[] replicas, Uuid[] directories, int[] isr, int[] removingReplicas,
                                  int[] addingReplicas, int leader, LeaderRecoveryState leaderRecoveryState,
                                  int leaderEpoch, int partitionEpoch, int[] elr, int[] lastKnownElr,
                                  long classicToDisklessStartOffset,
                                  List<InitDisklessLogFields.ProducerStateEntry> disklessProducerStates,
                                  int disklessLeaderEpoch,
                                  boolean classicPrefixInRemoteStorage,
                                  int lastClassicLeaderEpoch,
                                  int initialDisklessLeaderEpoch) {
        Objects.requireNonNull(directories);
        if (directories.length > 0 && directories.length != replicas.length) {
            throw new IllegalArgumentException("The lengths for replicas and directories do not match.");
        }
        this.replicas = replicas;
        this.directories = directories;
        this.isr = isr;
        this.removingReplicas = removingReplicas;
        this.addingReplicas = addingReplicas;
        this.leader = leader;
        this.leaderRecoveryState = leaderRecoveryState;
        this.leaderEpoch = leaderEpoch;
        this.partitionEpoch = partitionEpoch;
        this.classicToDisklessStartOffset = classicToDisklessStartOffset;
        this.disklessProducerStates = disklessProducerStates != null ? disklessProducerStates : List.of();
        this.disklessLeaderEpoch = disklessLeaderEpoch;
        this.classicPrefixInRemoteStorage = classicPrefixInRemoteStorage;
        this.lastClassicLeaderEpoch = lastClassicLeaderEpoch;
        this.initialDisklessLeaderEpoch = initialDisklessLeaderEpoch;

        // We could parse a lower version record without elr/lastKnownElr.
        this.elr = elr == null ? new int[0] : elr;
        this.lastKnownElr = lastKnownElr == null ? new int[0] : lastKnownElr;
    }

    public PartitionRegistration merge(PartitionChangeRecord record) {
        int[] newReplicas = (record.replicas() == null) ?
            replicas : Replicas.toArray(record.replicas());
        Uuid[] newDirectories = defaultToMigrating(
                (record.directories() == null) ?
                        directories : Uuid.toArray(checkDirectories(record)),
                newReplicas.length
        );
        int[] newIsr = (record.isr() == null) ? isr : Replicas.toArray(record.isr());
        int[] newRemovingReplicas = (record.removingReplicas() == null) ?
            removingReplicas : Replicas.toArray(record.removingReplicas());
        int[] newAddingReplicas = (record.addingReplicas() == null) ?
            addingReplicas : Replicas.toArray(record.addingReplicas());

        int newLeader;
        int newLeaderEpoch;
        if (record.leader() == NO_LEADER_CHANGE) {
            newLeader = leader;
            newLeaderEpoch = leaderEpoch;
        } else {
            newLeader = record.leader();
            newLeaderEpoch = leaderEpoch + 1;
        }

        LeaderRecoveryState newLeaderRecoveryState = leaderRecoveryState.changeTo(record.leaderRecoveryState());

        int[] newElr = (record.eligibleLeaderReplicas() == null) ? elr : Replicas.toArray(record.eligibleLeaderReplicas());
        int[] newLastKnownElr = (record.lastKnownElr() == null) ? lastKnownElr : Replicas.toArray(record.lastKnownElr());
        OptionalLong recordStartOffset =
            InitDisklessLogFields.decodeClassicToDisklessStartOffsetIfPresent(record.unknownTaggedFields());
        long newClassicToDisklessStartOffset = recordStartOffset.orElse(classicToDisklessStartOffset);

        List<InitDisklessLogFields.ProducerStateEntry> newDisklessProducerStates;
        int newDisklessLeaderEpoch;
        int newLastClassicLeaderEpoch;
        int newInitialDisklessLeaderEpoch;
        // A negative start offset is a switch-undo, so we must drop stale diskless metadata
        if (recordStartOffset.isPresent() && recordStartOffset.getAsLong() < 0) {
            newDisklessProducerStates = List.of();
            newDisklessLeaderEpoch = NO_DISKLESS_LEADER_EPOCH;
            newLastClassicLeaderEpoch = NO_LAST_CLASSIC_LEADER_EPOCH;
            newInitialDisklessLeaderEpoch = NO_DISKLESS_LEADER_EPOCH;
        } else {
            newDisklessProducerStates = InitDisklessLogFields.decodeProducerStatesIfPresent(record.unknownTaggedFields())
                .orElse(disklessProducerStates);
            newDisklessLeaderEpoch = InitDisklessLogFields.decodeDisklessLeaderEpoch(record.unknownTaggedFields());
            if (newDisklessLeaderEpoch == NO_DISKLESS_LEADER_EPOCH) {
                newDisklessLeaderEpoch = disklessLeaderEpoch;
            }
            newLastClassicLeaderEpoch = InitDisklessLogFields.decodeLastClassicLeaderEpoch(record.unknownTaggedFields());
            if (newLastClassicLeaderEpoch == NO_LAST_CLASSIC_LEADER_EPOCH) {
                newLastClassicLeaderEpoch = lastClassicLeaderEpoch;
            }
            newInitialDisklessLeaderEpoch = InitDisklessLogFields.decodeInitialDisklessLeaderEpoch(record.unknownTaggedFields());
            if (newInitialDisklessLeaderEpoch == NO_DISKLESS_LEADER_EPOCH) {
                newInitialDisklessLeaderEpoch = initialDisklessLeaderEpoch;
            }
        }
        boolean newClassicPrefixInRemoteStorage = InitDisklessLogFields.decodeClassicPrefixInRemoteStorageIfPresent(record.unknownTaggedFields())
            .orElse(classicPrefixInRemoteStorage);
        return new PartitionRegistration(newReplicas,
            newDirectories,
            newIsr,
            newRemovingReplicas,
            newAddingReplicas,
            newLeader,
            newLeaderRecoveryState,
            newLeaderEpoch,
            partitionEpoch + 1,
            newElr,
            newLastKnownElr,
            newClassicToDisklessStartOffset,
            newDisklessProducerStates,
            newDisklessLeaderEpoch,
            newClassicPrefixInRemoteStorage,
            newLastClassicLeaderEpoch,
            newInitialDisklessLeaderEpoch);
    }

    public PartitionRegistration withClassicToDisklessStartOffset(long classicToDisklessStartOffset) {
        return new PartitionRegistration(replicas, directories, isr, removingReplicas,
            addingReplicas, leader, leaderRecoveryState, leaderEpoch, partitionEpoch,
            elr, lastKnownElr, classicToDisklessStartOffset, disklessProducerStates, disklessLeaderEpoch,
            classicPrefixInRemoteStorage, lastClassicLeaderEpoch, initialDisklessLeaderEpoch);
    }

    public String diff(PartitionRegistration prev) {
        StringBuilder builder = new StringBuilder();
        String prefix = "";
        if (!Arrays.equals(replicas, prev.replicas)) {
            builder.append(prefix).append("replicas: ").
                append(Arrays.toString(prev.replicas)).
                append(" -> ").append(Arrays.toString(replicas));
            prefix = ", ";
        }
        if (!Arrays.equals(directories, prev.directories)) {
            builder.append(prefix).append("directories: ").
                    append(Arrays.toString(prev.directories)).
                    append(" -> ").append(Arrays.toString(directories));
            prefix = ", ";
        }
        if (!Arrays.equals(isr, prev.isr)) {
            builder.append(prefix).append("isr: ").
                append(Arrays.toString(prev.isr)).
                append(" -> ").append(Arrays.toString(isr));
            prefix = ", ";
        }
        if (!Arrays.equals(removingReplicas, prev.removingReplicas)) {
            builder.append(prefix).append("removingReplicas: ").
                append(Arrays.toString(prev.removingReplicas)).
                append(" -> ").append(Arrays.toString(removingReplicas));
            prefix = ", ";
        }
        if (!Arrays.equals(addingReplicas, prev.addingReplicas)) {
            builder.append(prefix).append("addingReplicas: ").
                append(Arrays.toString(prev.addingReplicas)).
                append(" -> ").append(Arrays.toString(addingReplicas));
            prefix = ", ";
        }
        if (leader != prev.leader) {
            builder.append(prefix).append("leader: ").
                append(prev.leader).append(" -> ").append(leader);
            prefix = ", ";
        }
        if (leaderRecoveryState != prev.leaderRecoveryState) {
            builder.append(prefix).append("leaderRecoveryState: ").
                append(prev.leaderRecoveryState).append(" -> ").append(leaderRecoveryState);
            prefix = ", ";
        }
        if (leaderEpoch != prev.leaderEpoch) {
            builder.append(prefix).append("leaderEpoch: ").
                append(prev.leaderEpoch).append(" -> ").append(leaderEpoch);
            prefix = ", ";
        }
        if (!Arrays.equals(elr, prev.elr)) {
            builder.append(prefix).append("elr: ").
                append(Arrays.toString(prev.elr)).
                append(" -> ").append(Arrays.toString(elr));
            prefix = ", ";
        }
        if (!Arrays.equals(lastKnownElr, prev.lastKnownElr)) {
            builder.append(prefix).append("lastKnownElr: ").
                append(Arrays.toString(prev.lastKnownElr)).
                append(" -> ").append(Arrays.toString(lastKnownElr));
            prefix = ", ";
        }
        if (partitionEpoch != prev.partitionEpoch) {
            builder.append(prefix).append("partitionEpoch: ").
                append(prev.partitionEpoch).append(" -> ").append(partitionEpoch);
            prefix = ", ";
        }
        if (classicToDisklessStartOffset != prev.classicToDisklessStartOffset) {
            builder.append(prefix).append("classicToDisklessStartOffset: ").
                append(prev.classicToDisklessStartOffset).append(" -> ").append(classicToDisklessStartOffset);
            prefix = ", ";
        }
        if (!Objects.equals(disklessProducerStates, prev.disklessProducerStates)) {
            builder.append(prefix).append("disklessProducerStates: ").
                append(prev.disklessProducerStates.size()).append(" entries -> ").
                append(disklessProducerStates.size()).append(" entries");
            prefix = ", ";
        }
        if (disklessLeaderEpoch != prev.disklessLeaderEpoch) {
            builder.append(prefix).append("disklessLeaderEpoch: ").
                append(prev.disklessLeaderEpoch).append(" -> ").append(disklessLeaderEpoch);
            prefix = ", ";
        }
        if (classicPrefixInRemoteStorage != prev.classicPrefixInRemoteStorage) {
            builder.append(prefix).append("classicPrefixInRemoteStorage: ").
                append(prev.classicPrefixInRemoteStorage).append(" -> ").append(classicPrefixInRemoteStorage);
            prefix = ", ";
        }
        if (lastClassicLeaderEpoch != prev.lastClassicLeaderEpoch) {
            builder.append(prefix).append("lastClassicLeaderEpoch: ").
                append(prev.lastClassicLeaderEpoch).append(" -> ").append(lastClassicLeaderEpoch);
            prefix = ", ";
        }
        if (initialDisklessLeaderEpoch != prev.initialDisklessLeaderEpoch) {
            builder.append(prefix).append("initialDisklessLeaderEpoch: ").
                append(prev.initialDisklessLeaderEpoch).append(" -> ").append(initialDisklessLeaderEpoch);
        }
        return builder.toString();
    }

    public void maybeLogPartitionChange(Logger log, String description, PartitionRegistration prev) {
        if (electionWasUnclean(this.leaderRecoveryState.value())) {
            log.info("UNCLEAN partition change for {}: {}", description, diff(prev));
        } else if (log.isDebugEnabled()) {
            log.debug("partition change for {}: {}", description, diff(prev));
        }
    }

    public boolean hasLeader() {
        return leader != LeaderConstants.NO_LEADER;
    }

    public boolean hasPreferredLeader() {
        return leader == preferredReplica();
    }

    public int preferredReplica() {
        return replicas.length == 0 ? LeaderConstants.NO_LEADER : replicas[0];
    }

    public Uuid directory(int replica) {
        for (int i = 0; i < replicas.length; i++) {
            if (replicas[i] == replica) {
                return directories[i];
            }
        }
        throw new IllegalArgumentException("Replica " + replica + " is not assigned to this partition.");
    }

    public ApiMessageAndVersion toRecord(Uuid topicId, int partitionId, ImageWriterOptions options) {
        PartitionRecord record = new PartitionRecord().
            setPartitionId(partitionId).
            setTopicId(topicId).
            setReplicas(Replicas.toList(replicas)).
            setIsr(Replicas.toList(isr)).
            setRemovingReplicas(Replicas.toList(removingReplicas)).
            setAddingReplicas(Replicas.toList(addingReplicas)).
            setLeader(leader).
            setLeaderRecoveryState(leaderRecoveryState.value()).
            setLeaderEpoch(leaderEpoch).
            setPartitionEpoch(partitionEpoch);
        if (options.isEligibleLeaderReplicasEnabled()) {
            // The following are tagged fields, we should only set them when there are some contents, in order to save
            // spaces.
            if (elr.length > 0) record.setEligibleLeaderReplicas(Replicas.toList(elr));
            if (lastKnownElr.length > 0) record.setLastKnownElr(Replicas.toList(lastKnownElr));
        }
        if (classicToDisklessStartOffset != NO_CLASSIC_TO_DISKLESS_START_OFFSET) {
            record.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(classicToDisklessStartOffset));
            if (!disklessProducerStates.isEmpty()) {
                record.unknownTaggedFields().add(
                    InitDisklessLogFields.encodeProducerStates(disklessProducerStates));
            }
        }
        if (disklessLeaderEpoch != NO_DISKLESS_LEADER_EPOCH) {
            record.unknownTaggedFields().add(
                InitDisklessLogFields.encodeDisklessLeaderEpoch(disklessLeaderEpoch));
        }

        if (classicPrefixInRemoteStorage) {
            record.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
        }
        if (lastClassicLeaderEpoch != NO_LAST_CLASSIC_LEADER_EPOCH) {
            record.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(lastClassicLeaderEpoch));
        }
        if (initialDisklessLeaderEpoch != NO_DISKLESS_LEADER_EPOCH) {
            record.unknownTaggedFields().add(
                InitDisklessLogFields.encodeInitialDisklessLeaderEpoch(initialDisklessLeaderEpoch));
        }

        if (options.metadataVersion() == null) {
            options.handleLoss("the metadata version");
            return new ApiMessageAndVersion(record, (short) 0);
        }
        if (options.metadataVersion().isDirectoryAssignmentSupported()) {
            record.setDirectories(Uuid.toList(directories));
        } else {
            for (Uuid directory : directories) {
                if (!DirectoryId.MIGRATING.equals(directory)) {
                    options.handleLoss("the directory assignment state of one or more replicas");
                    break;
                }
            }
        }
        return new ApiMessageAndVersion(record, options.metadataVersion().partitionRecordVersion());
    }

    public LeaderAndIsrRequest.PartitionState toLeaderAndIsrPartitionState(TopicPartition tp,
                                                                           boolean isNew) {
        return new LeaderAndIsrRequest.PartitionState().
            setTopicName(tp.topic()).
            setPartitionIndex(tp.partition()).
            setControllerEpoch(-1).
            setLeader(leader).
            setLeaderEpoch(leaderEpoch).
            setIsr(Replicas.toList(isr)).
            setPartitionEpoch(partitionEpoch).
            setReplicas(Replicas.toList(replicas)).
            setAddingReplicas(Replicas.toList(addingReplicas)).
            setRemovingReplicas(Replicas.toList(removingReplicas)).
            setLeaderRecoveryState(leaderRecoveryState.value()).
            setIsNew(isNew);
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(replicas), Arrays.hashCode(isr), Arrays.hashCode(removingReplicas),
            Arrays.hashCode(directories), Arrays.hashCode(elr), Arrays.hashCode(lastKnownElr),
            Arrays.hashCode(addingReplicas), leader, leaderRecoveryState, leaderEpoch, partitionEpoch,
            classicToDisklessStartOffset, disklessProducerStates, disklessLeaderEpoch, classicPrefixInRemoteStorage,
            lastClassicLeaderEpoch, initialDisklessLeaderEpoch);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PartitionRegistration other)) return false;
        return Arrays.equals(replicas, other.replicas) &&
            Arrays.equals(directories, other.directories) &&
            Arrays.equals(isr, other.isr) &&
            Arrays.equals(removingReplicas, other.removingReplicas) &&
            Arrays.equals(addingReplicas, other.addingReplicas) &&
            Arrays.equals(elr, other.elr) &&
            Arrays.equals(lastKnownElr, other.lastKnownElr) &&
            leader == other.leader &&
            leaderRecoveryState == other.leaderRecoveryState &&
            leaderEpoch == other.leaderEpoch &&
            partitionEpoch == other.partitionEpoch &&
            classicToDisklessStartOffset == other.classicToDisklessStartOffset &&
            Objects.equals(disklessProducerStates, other.disklessProducerStates) &&
            disklessLeaderEpoch == other.disklessLeaderEpoch &&
            classicPrefixInRemoteStorage == other.classicPrefixInRemoteStorage &&
            lastClassicLeaderEpoch == other.lastClassicLeaderEpoch &&
            initialDisklessLeaderEpoch == other.initialDisklessLeaderEpoch;
    }

    @Override
    public String toString() {
        return "PartitionRegistration(" + "replicas=" + Arrays.toString(replicas) +
                ", directories=" + Arrays.toString(directories) +
                ", isr=" + Arrays.toString(isr) +
                ", removingReplicas=" + Arrays.toString(removingReplicas) +
                ", addingReplicas=" + Arrays.toString(addingReplicas) +
                ", elr=" + Arrays.toString(elr) +
                ", lastKnownElr=" + Arrays.toString(lastKnownElr) +
                ", leader=" + leader +
                ", leaderRecoveryState=" + leaderRecoveryState +
                ", leaderEpoch=" + leaderEpoch +
                ", partitionEpoch=" + partitionEpoch +
                ", classicToDisklessStartOffset=" + classicToDisklessStartOffset +
                ", disklessProducerStates=" + disklessProducerStates +
                ", disklessLeaderEpoch=" + disklessLeaderEpoch +
                ", classicPrefixInRemoteStorage=" + classicPrefixInRemoteStorage +
                ", lastClassicLeaderEpoch=" + lastClassicLeaderEpoch +
                ", initialDisklessLeaderEpoch=" + initialDisklessLeaderEpoch +
                ")";
    }
}
