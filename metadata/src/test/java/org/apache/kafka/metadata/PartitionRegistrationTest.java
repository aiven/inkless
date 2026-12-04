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
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.requests.LeaderAndIsrRequest;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.UnwritableMetadataException;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;


@Timeout(40)
public class PartitionRegistrationTest {
    @Test
    public void testElectionWasUnclean() {
        assertFalse(PartitionRegistration.electionWasUnclean(LeaderRecoveryState.RECOVERED.value()));
        assertTrue(PartitionRegistration.electionWasUnclean(LeaderRecoveryState.RECOVERING.value()));
    }

    @Test
    public void testPartitionControlInfoMergeAndDiff() {
        PartitionRegistration a = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(0).build();
        PartitionRegistration b = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{3}).setLeader(3).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(1).setPartitionEpoch(1).build();
        PartitionRegistration c = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1}).setLastKnownElr(new int[]{3}).setElr(new int[]{2}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(1).build();
        assertEquals(b, a.merge(new PartitionChangeRecord().
            setLeader(3).setIsr(List.of(3))));
        assertEquals("isr: [1, 2] -> [3], leader: 1 -> 3, leaderEpoch: 0 -> 1, partitionEpoch: 0 -> 1",
            b.diff(a));
        assertEquals("isr: [1, 2] -> [1], elr: [] -> [2], lastKnownElr: [] -> [3], partitionEpoch: 0 -> 1",
            c.diff(a));
    }

    @Test
    public void testRecordRoundTrip() {
        PartitionRegistration registrationA = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).
            setDirectories(DirectoryId.migratingArray(3)).
            setIsr(new int[]{1, 2}).setRemovingReplicas(new int[]{1}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(0).build();
        Uuid topicId = Uuid.fromString("OGdAI5nxT_m-ds3rJMqPLA");
        int partitionId = 4;
        ApiMessageAndVersion record = registrationA.toRecord(topicId, partitionId,
            new ImageWriterOptions.Builder(MetadataVersion.IBP_3_7_IV0).build()); // highest MV for PartitionRecord v0
        PartitionRegistration registrationB =
            new PartitionRegistration((PartitionRecord) record.message());
        assertEquals(registrationA, registrationB);
    }

    @Test
    public void testToLeaderAndIsrPartitionState() {
        PartitionRegistration a = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).
                setDirectories(new Uuid[]{
                    Uuid.fromString("NSmkU0ieQuy2IHN59Ce0Bw"),
                    Uuid.fromString("Y8N9gnSKSLKKFCioX2laGA"),
                    Uuid.fromString("Oi7nvb8KQPyaGEqr4JtCRw")
                }).
            setIsr(new int[]{1, 2}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(123).setPartitionEpoch(456).build();
        PartitionRegistration b = new PartitionRegistration.Builder().
            setReplicas(new int[]{2, 3, 4}).
                setDirectories(new Uuid[]{
                    Uuid.fromString("tAn3q03aQAWEYkNajXm3lA"),
                    Uuid.fromString("zgj8rqatTmWMyWBsRZyiVg"),
                    Uuid.fromString("bAAlGAz1TN2doZjtWlvhRQ")
                }).
            setIsr(new int[]{2, 3, 4}).setLeader(2).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(234).setPartitionEpoch(567).build();
        assertEquals(new LeaderAndIsrRequest.PartitionState().
                setTopicName("foo").
                setPartitionIndex(1).
                setControllerEpoch(-1).
                setLeader(1).
                setLeaderEpoch(123).
                setIsr(List.of(1, 2)).
                setPartitionEpoch(456).
                setReplicas(List.of(1, 2, 3)).
                setAddingReplicas(List.of()).
                setRemovingReplicas(List.of()).
                setIsNew(true).toString(),
            a.toLeaderAndIsrPartitionState(new TopicPartition("foo", 1), true).toString());
        assertEquals(new LeaderAndIsrRequest.PartitionState().
                setTopicName("bar").
                setPartitionIndex(0).
                setControllerEpoch(-1).
                setLeader(2).
                setLeaderEpoch(234).
                setIsr(List.of(2, 3, 4)).
                setPartitionEpoch(567).
                setReplicas(List.of(2, 3, 4)).
                setAddingReplicas(List.of()).
                setRemovingReplicas(List.of()).
                setIsNew(false).toString(),
            b.toLeaderAndIsrPartitionState(new TopicPartition("bar", 0), false).toString());
    }

    @Test
    public void testMergePartitionChangeRecordWithReassignmentData() {
        Uuid dir1 = Uuid.fromString("FbRuu7CeQtq5YFreEzg16g");
        Uuid dir2 = Uuid.fromString("4rtHTelWSSStAFMODOg3cQ");
        Uuid dir3 = Uuid.fromString("Id1WXzHURROilVxZWJNZlw");
        PartitionRegistration partition0 = new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).
            setDirectories(new Uuid[]{dir1, dir2, dir3}).
            setIsr(new int[] {1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).build();
        PartitionRegistration partition1 = partition0.merge(new PartitionChangeRecord().
            setRemovingReplicas(List.of(3)).
            setAddingReplicas(List.of(4)).
            setReplicas(List.of(1, 2, 3, 4)).
            setDirectories(List.of(dir1, dir2, dir3, DirectoryId.UNASSIGNED)));
        assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4}).
            setDirectories(new Uuid[]{dir1, dir2, dir3, DirectoryId.UNASSIGNED}).
            setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {3}).setAddingReplicas(new int[] {4}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(201).build(), partition1);
        PartitionRegistration partition2 = partition1.merge(new PartitionChangeRecord().
            setIsr(List.of(1, 2, 4)).
            setRemovingReplicas(List.of()).
            setAddingReplicas(List.of()).
            setReplicas(List.of(1, 2, 4)).
            setDirectories(List.of(dir1, dir2, DirectoryId.UNASSIGNED)));
        assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 4}).
            setDirectories(new Uuid[]{dir1, dir2, DirectoryId.UNASSIGNED}).
            setIsr(new int[] {1, 2, 4}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(202).build(), partition2);
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingReplicas() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder();
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set replicas.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingIsr() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).setDirectories(new Uuid[]{DirectoryId.UNASSIGNED});
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set isr.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeader() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{DirectoryId.LOST}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0});

        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeaderRecoveryState() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{DirectoryId.MIGRATING}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader recovery state.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingLeaderEpoch() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(new Uuid[]{Uuid.fromString("OP4I696sRmCPanlNidxJYw")}).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set leader epoch.", exception.getMessage());
    }

    @Test
    public void testBuilderThrowsIllegalStateExceptionWhenMissingPartitionEpoch() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0}).
            setDirectories(DirectoryId.migratingArray(1)).
            setIsr(new int[]{0}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{0}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0);
        IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("You must set partition epoch.", exception.getMessage());
    }

    @Test
    public void testBuilderSuccess() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2}).
            setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{0, 1}).
            setElr(new int[]{2}).
            setLastKnownElr(new int[]{0, 1, 2}).
            setRemovingReplicas(new int[]{0}).
            setAddingReplicas(new int[]{1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        assertEquals(Replicas.toList(new int[]{0, 1, 2}), Replicas.toList(partitionRegistration.replicas));
        assertEquals(Replicas.toList(new int[]{0, 1}), Replicas.toList(partitionRegistration.isr));
        assertEquals(Replicas.toList(new int[]{2}), Replicas.toList(partitionRegistration.elr));
        assertEquals(Replicas.toList(new int[]{0, 1, 2}), Replicas.toList(partitionRegistration.lastKnownElr));
        assertEquals(Replicas.toList(new int[]{0}), Replicas.toList(partitionRegistration.removingReplicas));
        assertEquals(Replicas.toList(new int[]{1}), Replicas.toList(partitionRegistration.addingReplicas));
        assertEquals(0, partitionRegistration.leader);
        assertEquals(LeaderRecoveryState.RECOVERED, partitionRegistration.leaderRecoveryState);
        assertEquals(0, partitionRegistration.leaderEpoch);
        assertEquals(0, partitionRegistration.partitionEpoch);
    }

    @Test
    public void testBuilderSetsDefaultAddingAndRemovingReplicas() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1}).
            setDirectories(DirectoryId.migratingArray(2)).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.removingReplicas));
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
    }

    private static Stream<Arguments> metadataVersionsForTestPartitionRegistration() {
        return Stream.of(
            MetadataVersion.IBP_3_7_IV1,
            MetadataVersion.IBP_3_7_IV2,
            MetadataVersion.IBP_4_0_IV1
        ).map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("metadataVersionsForTestPartitionRegistration")
    public void testPartitionRegistrationToRecord(MetadataVersion metadataVersion) {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2, 3, 4}).
            setDirectories(new Uuid[]{
                DirectoryId.UNASSIGNED,
                Uuid.fromString("KBJBm9GVRAG9Ffe25odmmg"),
                DirectoryId.LOST,
                Uuid.fromString("7DZNT5qBS7yFF7VMMHS7kw"),
                Uuid.fromString("cJGPUZsMSEqbidOLYLOIXg")
            }).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0).
            setElr(new int[]{2, 3}).
            setLastKnownElr(new int[]{4});
        PartitionRegistration partitionRegistration = builder.build();
        Uuid topicID = Uuid.randomUuid();
        PartitionRecord expectRecord = new PartitionRecord().
            setTopicId(topicID).
            setPartitionId(0).
            setReplicas(List.of(0, 1, 2, 3, 4)).
            setIsr(List.of(0, 1)).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        if (metadataVersion.isElrSupported()) {
            expectRecord.
                setEligibleLeaderReplicas(List.of(2, 3)).
                setLastKnownElr(List.of(4));
        }
        if (metadataVersion.isDirectoryAssignmentSupported()) {
            expectRecord.setDirectories(List.of(
                    DirectoryId.UNASSIGNED,
                    Uuid.fromString("KBJBm9GVRAG9Ffe25odmmg"),
                    DirectoryId.LOST,
                    Uuid.fromString("7DZNT5qBS7yFF7VMMHS7kw"),
                    Uuid.fromString("cJGPUZsMSEqbidOLYLOIXg")
            ));
        }
        List<UnwritableMetadataException> exceptions = new ArrayList<>();
        ImageWriterOptions options = new ImageWriterOptions.Builder(metadataVersion).
                setEligibleLeaderReplicasEnabled(metadataVersion.isElrSupported()).
                setLossHandler(exceptions::add).
                build();
        assertEquals(new ApiMessageAndVersion(expectRecord, metadataVersion.partitionRecordVersion()),
            partitionRegistration.toRecord(topicID, 0, options));
        if (!metadataVersion.isDirectoryAssignmentSupported()) {
            assertTrue(exceptions.stream().
                    anyMatch(e -> e.getMessage().contains("the directory assignment state of one or more replicas")));
        }
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
    }

    @Test
    public void testPartitionRegistrationToRecord_ElrShouldBeNullIfEmpty() {
        PartitionRegistration.Builder builder = new PartitionRegistration.Builder().
            setReplicas(new int[]{0, 1, 2, 3, 4}).
            setDirectories(DirectoryId.migratingArray(5)).
            setIsr(new int[]{0, 1}).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).
            setPartitionEpoch(0);
        PartitionRegistration partitionRegistration = builder.build();
        Uuid topicID = Uuid.randomUuid();
        PartitionRecord expectRecord = new PartitionRecord().
            setTopicId(topicID).
            setPartitionId(0).
            setReplicas(List.of(0, 1, 2, 3, 4)).
            setIsr(List.of(0, 1)).
            setLeader(0).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
            setLeaderEpoch(0).
            setDirectories(List.of(DirectoryId.migratingArray(5))).
            setPartitionEpoch(0);
        List<UnwritableMetadataException> exceptions = new ArrayList<>();
        ImageWriterOptions options = new ImageWriterOptions.Builder(MetadataVersion.IBP_4_0_IV1).
            setLossHandler(exceptions::add).
            build();
        assertEquals(new ApiMessageAndVersion(expectRecord, (short) 2), partitionRegistration.toRecord(topicID, 0, options));
        assertEquals(Replicas.toList(Replicas.NONE), Replicas.toList(partitionRegistration.addingReplicas));
        assertTrue(exceptions.isEmpty());
    }

    @Property
    public void testConsistentEqualsAndHashCode(
        @ForAll("uniqueSamples") PartitionRegistration a,
        @ForAll("uniqueSamples") PartitionRegistration b
    ) {
        if (a.equals(b)) {
            assertEquals(a.hashCode(), b.hashCode(), "a=" + a + "\nb=" + b);
        }

        if (a.hashCode() != b.hashCode()) {
            assertNotEquals(a, b, "a=" + a + "\nb=" + b);
        }
    }

    @Provide
    Arbitrary<PartitionRegistration> uniqueSamples() {
        return Arbitraries.of(
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("HyTsxr8hT6Gq5heZMA2Bug"), Uuid.fromString("ePwTiSgFRvaKRBaUX3EcZQ"), Uuid.fromString("F3zwSDR1QWGKNNLMowVoYg")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("94alcrMLQ6GOV8EHfAxJnA"), Uuid.fromString("LlD2QCA5RpalzKwPsUTGpw"), Uuid.fromString("Ahfjx9j5SIKpmz48pTLFRg")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(101).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("KcXLjTpYSPGjM20DjHd5rA"), Uuid.fromString("NXiBSMNHSvWqvz3qM8a6Vg"), Uuid.fromString("yWinzh1DRD25nHuXUxLfBQ")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(201).setElr(new int[] {1, 2}).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1, 2, 3}).
                setDirectories(new Uuid[]{Uuid.fromString("9bDLWtoRRaKUToKixl3NUg"), Uuid.fromString("nLJMwhSUTEOU7DEI0U2GOw"), Uuid.fromString("ULAltTBAQlG2peJh9DZZrw")}).
                setLeader(2).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3}).setIsr(new int[] {1}).
                setDirectories(new Uuid[]{Uuid.fromString("kWM0QcMoRg6BHc7sdVsjZg"), Uuid.fromString("84F4VbPGTRWewKhlCYctbQ"), Uuid.fromString("W505iUM0S6a5Ds83d1WjcQ")}).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING).setLeaderEpoch(100).setPartitionEpoch(200).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {4, 5, 6}).setAddingReplicas(new int[] {1, 2, 3}).
                setDirectories(DirectoryId.unassignedArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {1, 2, 3}).setAddingReplicas(new int[] {4, 5, 6}).
                setDirectories(DirectoryId.migratingArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setLastKnownElr(new int[] {1, 2}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setRemovingReplicas(new int[] {1, 3}).
                setDirectories(DirectoryId.unassignedArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {1, 2, 3}).build(),
            new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 3, 4, 5, 6}).setIsr(new int[] {1, 2, 3}).setAddingReplicas(new int[] {4, 5, 6}).
                setDirectories(DirectoryId.migratingArray(6)).
                setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(100).setPartitionEpoch(200).setElr(new int[] {2, 3}).setLastKnownElr(new int[] {1, 2}).build()
        );

    }

    @Test
    public void testDirectories() {
        PartitionRegistration partitionRegistration = new PartitionRegistration.Builder().
                setReplicas(new int[] {3, 2, 1}).
                setDirectories(new Uuid[]{
                        Uuid.fromString("FbRuu7CeQtq5YFreEzg16g"),
                        Uuid.fromString("4rtHTelWSSStAFMODOg3cQ"),
                        Uuid.fromString("Id1WXzHURROilVxZWJNZlw")
                }).
                setIsr(new int[] {1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
                setLeaderEpoch(100).setPartitionEpoch(200).build();
        assertEquals(Uuid.fromString("Id1WXzHURROilVxZWJNZlw"), partitionRegistration.directory(1));
        assertEquals(Uuid.fromString("4rtHTelWSSStAFMODOg3cQ"), partitionRegistration.directory(2));
        assertEquals(Uuid.fromString("FbRuu7CeQtq5YFreEzg16g"), partitionRegistration.directory(3));
        assertThrows(IllegalArgumentException.class, () -> partitionRegistration.directory(4));
    }

    @Test
    public void testMigratingRecordDirectories() {
        PartitionRecord record = new PartitionRecord().
                setTopicId(Uuid.fromString("ONlQ7DDzQtGESsG499UDQg")).
                setPartitionId(0).
                setReplicas(List.of(0, 1)).
                setIsr(List.of(0, 1)).
                setLeader(0).
                setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()).
                setLeaderEpoch(0).
                setPartitionEpoch(0);
        PartitionRegistration registration = new PartitionRegistration(record);
        assertArrayEquals(new Uuid[]{DirectoryId.MIGRATING, DirectoryId.MIGRATING}, registration.directories);
    }

    @Test
    public void testDefaultClassicToDisklessStartOffset() {
        PartitionRegistration registration = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).build();
        assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, registration.classicToDisklessStartOffset);
    }

    @Test
    public void testWithClassicToDisklessStartOffset() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(10).setPartitionEpoch(20).build();

        PartitionRegistration updated = original.withClassicToDisklessStartOffset(42L);

        assertEquals(42L, updated.classicToDisklessStartOffset);
        assertArrayEquals(original.replicas, updated.replicas);
        assertArrayEquals(original.isr, updated.isr);
        assertEquals(original.leader, updated.leader);
        assertEquals(original.leaderEpoch, updated.leaderEpoch);
        assertEquals(original.partitionEpoch, updated.partitionEpoch);
        assertEquals(original.leaderRecoveryState, updated.leaderRecoveryState);
    }

    @Test
    public void testWithClassicToDisklessStartOffsetPreservesImmutability() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).build();

        PartitionRegistration updated = original.withClassicToDisklessStartOffset(100L);

        assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, original.classicToDisklessStartOffset);
        assertEquals(100L, updated.classicToDisklessStartOffset);
        assertNotEquals(original, updated);
    }

    @Test
    public void testMergePreservesDisklessFields() {
        List<InitDisklessLogFields.ProducerStateEntry> producerStates = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L),
            new InitDisklessLogFields.ProducerStateEntry(2L, (short) 1, 5, 15, 200L, 6000L)
        );
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessProducerStates(producerStates).build();

        PartitionRegistration merged = original.merge(new PartitionChangeRecord().
            setLeader(2).setIsr(List.of(2, 3)));

        assertEquals(42L, merged.classicToDisklessStartOffset);
        assertEquals(producerStates, merged.disklessProducerStates);
    }

    @Test
    public void testMergeStartOffsetWithoutProducerStatesTagPreservesProducerStates() {
        List<InitDisklessLogFields.ProducerStateEntry> producerStates = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L)
        );
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessProducerStates(producerStates).build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(99L));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(99L, merged.classicToDisklessStartOffset);
        assertEquals(producerStates, merged.disklessProducerStates);
    }

    @Test
    public void testMergeExplicitEmptyProducerStatesClearsThem() {
        List<InitDisklessLogFields.ProducerStateEntry> producerStates = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L)
        );
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessProducerStates(producerStates).build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeProducerStates(List.of()));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(List.of(), merged.disklessProducerStates);
    }

    @Test
    public void testDisklessFieldsInEqualsAndHashCode() {
        List<InitDisklessLogFields.ProducerStateEntry> states = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L)
        );
        PartitionRegistration a = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessProducerStates(states).build();
        PartitionRegistration b = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessProducerStates(states).build();
        PartitionRegistration c = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(99L).build();
        PartitionRegistration d = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).build();

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
        assertNotEquals(a, d);
    }

    @Test
    public void testSwitchPendingRoundTrip() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).
            setClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING).build();

        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, original.classicToDisklessStartOffset);

        Uuid topicId = Uuid.randomUuid();
        ApiMessageAndVersion record = original.toRecord(topicId, 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        PartitionRegistration restored = new PartitionRegistration(partitionRecord);
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, restored.classicToDisklessStartOffset);
    }

    @Test
    public void testMergeFromSwitchPendingToActualOffset() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).
            setClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING).build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(100L, merged.classicToDisklessStartOffset);
    }

    @Test
    public void testMergeAbortsSwitchWithExplicitMinusOne() {
        List<InitDisklessLogFields.ProducerStateEntry> producerStates = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L));
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(100L).
            setDisklessProducerStates(producerStates).setDisklessLeaderEpoch(7).build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, merged.classicToDisklessStartOffset);
        // Aborting must drop the dependent switch metadata from the previous completed switch.
        assertEquals(List.of(), merged.disklessProducerStates);
        assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, merged.disklessLeaderEpoch);
    }

    @Test
    public void testMergeReArmsSwitchWithExplicitMinusTwo() {
        List<InitDisklessLogFields.ProducerStateEntry> producerStates = List.of(
            new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L));
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).setClassicToDisklessStartOffset(100L).
            setDisklessProducerStates(producerStates).setDisklessLeaderEpoch(7).build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, merged.classicToDisklessStartOffset);
        // Re-arming must drop the dependent switch metadata so the next initDisklessLog re-captures it.
        assertEquals(List.of(), merged.disklessProducerStates);
        assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, merged.disklessLeaderEpoch);
    }

    @Test
    public void testMergePreservesSwitchPending() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).
            setClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING).build();

        PartitionRegistration merged = original.merge(new PartitionChangeRecord().
            setLeader(2).setIsr(List.of(2, 3)));

        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, merged.classicToDisklessStartOffset);
    }

    @Test
    public void testDefaultDisklessLeaderEpoch() {
        PartitionRegistration registration = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(0).setPartitionEpoch(0).build();
        assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, registration.disklessLeaderEpoch);
    }

    @Test
    public void testDisklessLeaderEpochRoundTrip() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(7).setPartitionEpoch(0).setClassicToDisklessStartOffset(42L).
            setDisklessLeaderEpoch(7).build();

        Uuid topicId = Uuid.randomUuid();
        ApiMessageAndVersion record = original.toRecord(topicId, 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        PartitionRegistration restored = new PartitionRegistration(partitionRecord);

        assertEquals(7, restored.disklessLeaderEpoch);
        assertEquals(42L, restored.classicToDisklessStartOffset);
        assertEquals(original, restored);
    }

    @Test
    public void testMergeCapturesDisklessLeaderEpoch() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(5).setPartitionEpoch(0).
            setClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING).build();

        // Simulates the initDisklessLog commit: it carries both the seal and the captured leader epoch.
        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
        changeRecord.unknownTaggedFields().add(
            InitDisklessLogFields.encodeDisklessLeaderEpoch(5));

        PartitionRegistration merged = original.merge(changeRecord);
        assertEquals(100L, merged.classicToDisklessStartOffset);
        assertEquals(5, merged.disklessLeaderEpoch);
    }

    @Test
    public void testMergePreservesDisklessLeaderEpoch() {
        PartitionRegistration original = new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(5).setPartitionEpoch(0).setClassicToDisklessStartOffset(100L).
            setDisklessLeaderEpoch(5).build();

        // A subsequent change record (e.g. a leader change) does not carry the diskless epoch tag.
        PartitionRegistration merged = original.merge(new PartitionChangeRecord().
            setLeader(2).setIsr(List.of(2, 3)));

        assertEquals(5, merged.disklessLeaderEpoch);
        assertEquals(100L, merged.classicToDisklessStartOffset);
    }

    private static PartitionRegistration.Builder classicPrefixBuilder() {
        return new PartitionRegistration.Builder().
            setReplicas(new int[]{1, 2, 3}).setDirectories(DirectoryId.unassignedArray(3)).
            setIsr(new int[]{1, 2, 3}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(5).setPartitionEpoch(0).setClassicToDisklessStartOffset(100L).
            setDisklessProducerStates(List.of(
                new InitDisklessLogFields.ProducerStateEntry(1L, (short) 0, 0, 10, 100L, 5000L))).
            setDisklessLeaderEpoch(5);
    }

    @Test
    public void testDefaultClassicPrefixInRemoteStorage() {
        PartitionRegistration registration = classicPrefixBuilder().build();
        assertFalse(registration.classicPrefixInRemoteStorage);
    }

    @Test
    public void testClassicPrefixInRemoteStorageRoundTrip() {
        PartitionRegistration original = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();

        ApiMessageAndVersion record = original.toRecord(Uuid.randomUuid(), 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        PartitionRegistration restored = new PartitionRegistration(partitionRecord);

        assertEquals(Optional.of(true),
            InitDisklessLogFields.decodeClassicPrefixInRemoteStorageIfPresent(partitionRecord.unknownTaggedFields()));
        assertTrue(restored.classicPrefixInRemoteStorage);
        assertEquals(original, restored);
    }

    @Test
    public void testFalseClassicPrefixInRemoteStorageWritesNoTag() {
        PartitionRegistration original = classicPrefixBuilder().build();

        ApiMessageAndVersion record = original.toRecord(Uuid.randomUuid(), 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();

        assertEquals(Optional.empty(),
            InitDisklessLogFields.decodeClassicPrefixInRemoteStorageIfPresent(partitionRecord.unknownTaggedFields()));
        assertFalse(new PartitionRegistration(partitionRecord).classicPrefixInRemoteStorage);
    }

    @Test
    public void testClassicPrefixInRemoteStorageSurvivesSnapshotWithoutOtherSwitchTags() {
        PartitionRegistration original = classicPrefixBuilder().
            setClassicToDisklessStartOffset(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET).
            setDisklessProducerStates(List.of()).
            setDisklessLeaderEpoch(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH).
            setClassicPrefixInRemoteStorage(true).build();

        ApiMessageAndVersion record = original.toRecord(Uuid.randomUuid(), 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRegistration restored = new PartitionRegistration((PartitionRecord) record.message());

        assertTrue(restored.classicPrefixInRemoteStorage);
    }

    @Test
    public void testMergeSetsClassicPrefixInRemoteStorage() {
        PartitionRegistration original = classicPrefixBuilder().build();

        PartitionChangeRecord changeRecord = new PartitionChangeRecord();
        changeRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());

        PartitionRegistration merged = original.merge(changeRecord);
        assertTrue(merged.classicPrefixInRemoteStorage);
        assertEquals(original.classicToDisklessStartOffset, merged.classicToDisklessStartOffset);
        assertEquals(original.disklessProducerStates, merged.disklessProducerStates);
        assertEquals(original.disklessLeaderEpoch, merged.disklessLeaderEpoch);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("changesWithoutClassicPrefixTag")
    public void testMergePreservesClassicPrefixInRemoteStorage(String name, PartitionChangeRecord changeRecord) {
        PartitionRegistration original = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();

        assertTrue(original.merge(changeRecord).classicPrefixInRemoteStorage);
    }

    private static Stream<Arguments> changesWithoutClassicPrefixTag() {
        PartitionChangeRecord sealOnly = new PartitionChangeRecord();
        sealOnly.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(90L));
        PartitionChangeRecord negativeSeal = new PartitionChangeRecord();
        negativeSeal.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET));
        return Stream.of(
            Arguments.of("isr only", new PartitionChangeRecord().setIsr(List.of(1, 2))),
            Arguments.of("leader only", new PartitionChangeRecord().setLeader(2)),
            Arguments.of("seal only", sealOnly),
            Arguments.of("negative seal", negativeSeal));
    }

    @Test
    public void testWithClassicToDisklessStartOffsetPreservesClassicPrefixInRemoteStorage() {
        PartitionRegistration original = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();

        assertTrue(original.withClassicToDisklessStartOffset(50L).classicPrefixInRemoteStorage);
    }

    @Test
    public void testClassicPrefixInRemoteStorageInEqualsAndHashCode() {
        PartitionRegistration a = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();
        PartitionRegistration b = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();
        PartitionRegistration c = classicPrefixBuilder().build();

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
    }

    @Test
    public void testClassicPrefixInRemoteStorageInDiffAndToString() {
        PartitionRegistration before = classicPrefixBuilder().setDisklessLeaderEpoch(
            PartitionRegistration.NO_DISKLESS_LEADER_EPOCH).build();
        PartitionRegistration after = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();

        // The flag entry must not run into the preceding disklessLeaderEpoch entry.
        assertTrue(after.diff(before).endsWith(
            "disklessLeaderEpoch: -1 -> 5, classicPrefixInRemoteStorage: false -> true"), after.diff(before));
        assertTrue(after.toString().contains("classicPrefixInRemoteStorage=true"));
    }

    @Test
    public void testLastClassicLeaderEpochRoundTrip() {
        PartitionRegistration original = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).
            setLastClassicLeaderEpoch(3).build();

        ApiMessageAndVersion record = original.toRecord(Uuid.randomUuid(), 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        PartitionRegistration restored = new PartitionRegistration(partitionRecord);

        assertEquals(3, InitDisklessLogFields.decodeLastClassicLeaderEpoch(partitionRecord.unknownTaggedFields()));
        assertEquals(3, restored.lastClassicLeaderEpoch);
        assertEquals(original, restored);
        assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH, classicPrefixBuilder().build().lastClassicLeaderEpoch);
    }

    @Test
    public void testMergeSetsPreservesAndDropsLastClassicLeaderEpoch() {
        PartitionChangeRecord flag = new PartitionChangeRecord();
        flag.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
        flag.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(3));
        PartitionRegistration flagged = classicPrefixBuilder().build().merge(flag);
        assertEquals(3, flagged.lastClassicLeaderEpoch);

        PartitionRegistration leaderChanged = flagged.merge(new PartitionChangeRecord().setLeader(2).setIsr(List.of(2, 3)));
        assertEquals(3, leaderChanged.lastClassicLeaderEpoch);

        PartitionChangeRecord undo = new PartitionChangeRecord();
        undo.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET));
        assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH, leaderChanged.merge(undo).lastClassicLeaderEpoch);
    }

    @Test
    public void testLastClassicLeaderEpochInEqualsDiffAndToString() {
        PartitionRegistration before = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).build();
        PartitionRegistration after = classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).
            setLastClassicLeaderEpoch(3).build();

        assertNotEquals(before, after);
        assertEquals(after, classicPrefixBuilder().setClassicPrefixInRemoteStorage(true).setLastClassicLeaderEpoch(3).build());
        assertEquals("lastClassicLeaderEpoch: -1 -> 3", after.diff(before));
        assertTrue(after.toString().contains("lastClassicLeaderEpoch=3"));
    }

    @Test
    public void testInitialDisklessLeaderEpochRoundTrip() {
        PartitionRegistration original = classicPrefixBuilder().setInitialDisklessLeaderEpoch(3).build();

        ApiMessageAndVersion record = original.toRecord(Uuid.randomUuid(), 0,
            new ImageWriterOptions.Builder(MetadataVersion.latestTesting()).build());
        PartitionRecord partitionRecord = (PartitionRecord) record.message();
        PartitionRegistration restored = new PartitionRegistration(partitionRecord);

        assertEquals(3, InitDisklessLogFields.decodeInitialDisklessLeaderEpoch(partitionRecord.unknownTaggedFields()));
        assertEquals(3, restored.initialDisklessLeaderEpoch);
        assertEquals(5, restored.disklessLeaderEpoch);
        assertEquals(original, restored);
        assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, classicPrefixBuilder().build().initialDisklessLeaderEpoch);
    }

    @Test
    public void testMergeKeepsInitialDisklessLeaderEpochUntilTheSwitchIsUndone() {
        PartitionRegistration pending = classicPrefixBuilder().
            setClassicToDisklessStartOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING).
            setDisklessProducerStates(List.of()).
            setDisklessLeaderEpoch(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH).build();

        PartitionChangeRecord sealCommit = new PartitionChangeRecord();
        sealCommit.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
        sealCommit.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(5));
        sealCommit.unknownTaggedFields().add(InitDisklessLogFields.encodeInitialDisklessLeaderEpoch(5));
        PartitionRegistration sealed = pending.merge(sealCommit);
        assertEquals(5, sealed.disklessLeaderEpoch);
        assertEquals(5, sealed.initialDisklessLeaderEpoch);

        // A lowered seal and the record that starts phase 2 set the diskless leader epoch again.
        PartitionChangeRecord loweredSeal = new PartitionChangeRecord();
        loweredSeal.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(90L));
        loweredSeal.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(6));
        PartitionRegistration lowered = sealed.merge(loweredSeal);
        assertEquals(6, lowered.disklessLeaderEpoch);
        assertEquals(5, lowered.initialDisklessLeaderEpoch);

        PartitionChangeRecord phaseTwo = new PartitionChangeRecord().setLeader(1);
        phaseTwo.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(7));
        phaseTwo.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
        PartitionRegistration inPhaseTwo = lowered.merge(phaseTwo);
        assertEquals(7, inPhaseTwo.disklessLeaderEpoch);
        assertEquals(5, inPhaseTwo.initialDisklessLeaderEpoch);

        PartitionChangeRecord undo = new PartitionChangeRecord();
        undo.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(
            PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET));
        assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, inPhaseTwo.merge(undo).initialDisklessLeaderEpoch);
    }

    @Test
    public void testInitialDisklessLeaderEpochInEqualsDiffAndToString() {
        PartitionRegistration before = classicPrefixBuilder().build();
        PartitionRegistration after = classicPrefixBuilder().setInitialDisklessLeaderEpoch(3).build();

        assertNotEquals(before, after);
        assertEquals(after, classicPrefixBuilder().setInitialDisklessLeaderEpoch(3).build());
        assertEquals("initialDisklessLeaderEpoch: -1 -> 3", after.diff(before));
        assertTrue(after.toString().contains("initialDisklessLeaderEpoch=3"));
    }
}
